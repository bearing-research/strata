/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowDown, ArrowRightToLine, ArrowUp, Check, ChevronDown, ChevronRight, Copy, FlaskConical, GitBranch, Hourglass, Info, Pencil, Play, Plus, RotateCw, Search, Send, Settings, Square, TriangleAlert, X, Zap, } from '@lucide/vue';
import { computed, defineAsyncComponent, onUnmounted, ref, watch } from 'vue';
import { useCodemirror } from '../composables/useCodemirror';
import { useNotebook } from '../stores/notebook';
import { cellReads } from '../utils/cellReads';
import { editCell, registerCellFocus } from '../utils/cellFocus';
import { gutterSlots, splitGutter } from '../utils/gutterActions';
import OverflowMenu from './OverflowMenu.vue';
import CellArtifactStrip from './CellArtifactStrip.vue';
import DataTable from './DataTable.vue';
import HtmlOutput from './HtmlOutput.vue';
import WidgetCell from './WidgetCell.vue';
import { remoteDispatchBadge, resolveEffectiveWorkerEntry, summarizeRemoteExecutionState, summarizeRemoteExecutionIssue, workerTransportLabel, workerWarningForEntry, showsWorkerBadge, } from '../utils/notebookWorkers';
import { inputWeightBadge } from '../utils/inputWeights';
import { mountProgressLabel } from '../utils/mountProgress';
import { authorBadgeLabel, authorTitle } from '../utils/cellAuthorship';
import { cacheBadgeLabel, cacheBadgeTitle, durationLabel } from '../utils/cacheBadge';
import { cellDotTitle } from '../utils/cellRunBadge';
import { normalizePackageName } from '../utils/installSuggestion';
import { CELL_STATES, cellState } from '../utils/cellState';
import { renderMarkdownToHtml } from '../utils/markdown';
import { isStructuredStream, parsePartialJson } from '../utils/partialJson';
const { defineProps, defineEmits, } = {};
const InspectPanel = defineAsyncComponent(() => import('./InspectPanel.vue'));
const TestsPanel = defineAsyncComponent(() => import('./TestsPanel.vue'));
const CheckpointsPanel = defineAsyncComponent(() => import('./CheckpointsPanel.vue'));
const props = defineProps();
const emit = defineEmits();
const { notebook, dagEdges, connected, environmentMutationActive, environmentOperation, updateSource, flushCellSource, takeOverCell, focusCellPresence, othersOnCell, cellLocks, openInspect, isInspecting: storeIsInspecting, closeInspect, isTesting: storeIsTesting, toggleTests, availableWorkers, addDependencyAction, addRPackageAction, setVariantActive, selectVariantDisplay, variantDisplayCellId, addVariant, cancelCellWebSocket, } = useNotebook();
const reads = computed(() => cellReads(props.cell.id, props.cell.references, dagEdges.value));
const variantGroup = computed(() => {
    if (!props.cell.variantGroup)
        return null;
    return notebook.variantGroups.find((g) => g.group === props.cell.variantGroup) ?? null;
});
// In sweep mode every member runs, so the "active" tab is the locally selected
// display cell rather than the backend's active pointer.
const isSweepVariant = computed(() => variantGroup.value?.mode === 'sweep');
const variantSelectedCellId = computed(() => variantGroup.value
    ? isSweepVariant.value
        ? variantDisplayCellId(variantGroup.value)
        : variantGroup.value.activeCellId
    : '');
function onVariantTabClick(member) {
    if (!variantGroup.value)
        return;
    if (isSweepVariant.value) {
        selectVariantDisplay(variantGroup.value.group, member.cellId);
    }
    else {
        setVariantActive(variantGroup.value.group, member.name);
    }
}
// Sweep-group rollup: per-member status counts and a run-all over every variant.
const variantMemberCells = computed(() => (variantGroup.value?.members ?? [])
    .map((m) => notebook.cells.find((c) => c.id === m.cellId))
    .filter((c) => Boolean(c)));
const variantGroupReadyCount = computed(() => variantMemberCells.value.filter((c) => c.status === 'ready').length);
function runVariantGroup() {
    for (const m of variantGroup.value?.members ?? [])
        emit('run', m.cellId);
}
const isInspecting = computed(() => storeIsInspecting(props.cell.id));
function toggleInspect() {
    if (isInspecting.value) {
        closeInspect(props.cell.id);
        return;
    }
    openInspect(props.cell.id);
}
// Cell unit tests (Python only).
const notebookId = computed(() => notebook.sessionId);
/** The 20-row preview arrives as column-keyed dicts; the data grid renders
 * positional rows to match the paging endpoint. Convert once per output. */
function previewArraysFor(output) {
    const cols = output.columns ?? [];
    return (output.rows ?? []).map((row) => cols.map((col) => row[col]));
}
const isPythonCell = computed(() => props.cell.language === 'python');
// Widget cells show controls instead of the editor; this reveals the source.
const widgetShowSource = ref(false);
const isTesting = computed(() => storeIsTesting(props.cell.id));
const showCheckpoints = ref(false);
const testBadge = computed(() => {
    const cell = props.cell;
    if (cell.testStatus === 'running') {
        return { text: '…', cls: 'running', title: 'Running tests…' };
    }
    const r = cell.testResult;
    if (!r)
        return null;
    if (r.pytestUnavailable) {
        return { text: '!', cls: 'error', title: 'pytest is not installed in this notebook' };
    }
    const total = r.passed + r.failed + r.errored;
    const suffix = r.stale ? ' · stale' : '';
    const cls = r.stale
        ? 'stale'
        : r.errored > 0
            ? 'error'
            : r.failed > 0
                ? 'fail'
                : 'pass';
    return {
        text: `${r.passed}/${total}${suffix}`,
        cls,
        title: r.stale
            ? 'Tests are stale: the cell or its tests changed since the last run'
            : `${r.passed} passed, ${r.failed} failed, ${r.errored} errored`,
    };
});
// In order of use: what a short cell has no room for goes in its "more" menu.
const gutterActions = computed(() => {
    const id = props.cell.id;
    const blocked = !connected.value || environmentMutationActive.value;
    const actions = [];
    if (props.cell.language !== 'markdown' && props.cell.status !== 'running') {
        actions.push({
            key: 'run',
            label: 'Run',
            title: 'Run (Shift+Enter)',
            icon: Play,
            fill: true,
            disabled: blocked,
            run: () => emit('run', id),
        }, {
            key: 'rerun',
            label: 'Rerun',
            title: 'Rerun: force re-execute, bypass cache (Cmd+Shift+Enter)',
            icon: RotateCw,
            testid: 'cell-rerun-button',
            disabled: blocked,
            run: () => emit('rerun', id),
        });
    }
    else if (props.cell.language !== 'markdown') {
        actions.push({
            key: 'cancel',
            label: 'Cancel running cell',
            title: 'Cancel running cell',
            icon: Square,
            fill: true,
            cls: 'cancel-btn',
            testid: 'cancel-cell-button',
            run: cancelThisCell,
        });
    }
    actions.push({ key: 'up', label: 'Move up', title: 'Move up', icon: ArrowUp, run: () => emit('moveUp', id) }, {
        key: 'down',
        label: 'Move down',
        title: 'Move down',
        icon: ArrowDown,
        run: () => emit('moveDown', id),
    }, {
        key: 'add',
        label: 'Add cell below',
        title: 'Add cell below',
        icon: Plus,
        run: () => emit('addBelow', id),
    }, {
        key: 'delete',
        label: 'Delete cell',
        title: 'Delete cell',
        icon: X,
        run: () => emit('delete', id),
    }, {
        key: 'duplicate',
        label: 'Duplicate cell',
        title: 'Duplicate cell',
        icon: Copy,
        run: () => emit('duplicate', id),
    }, {
        key: 'fold',
        label: folded.value ? 'Expand cell' : 'Collapse cell',
        title: folded.value ? 'Expand cell' : 'Collapse cell',
        icon: folded.value ? ChevronRight : ChevronDown,
        active: folded.value,
        run: () => (folded.value = !folded.value),
    }, {
        key: 'inspect',
        label: 'Inspect inputs',
        title: 'Inspect inputs',
        icon: Search,
        active: isInspecting.value,
        run: toggleInspect,
    });
    if (isPythonCell.value) {
        actions.push({
            key: 'tests',
            label: 'Unit tests',
            title: testBadge.value?.title ?? 'Unit tests',
            icon: FlaskConical,
            cls: 'tests-toggle',
            active: isTesting.value,
            run: () => toggleTests(id),
        }, {
            key: 'checkpoints',
            label: 'Checkpoints',
            title: 'Checkpoints: branch a run from one',
            icon: GitBranch,
            testid: 'cell-checkpoints-button',
            active: showCheckpoints.value,
            run: () => (showCheckpoints.value = !showCheckpoints.value),
        });
    }
    return actions;
});
// The gutter is as tall as its cell.
const gutterEl = ref(null);
const gutterHeight = ref(Infinity);
const gutterObserver = new ResizeObserver(([entry]) => {
    if (entry)
        gutterHeight.value = entry.target.offsetHeight;
});
watch(gutterEl, (el, old) => {
    if (old)
        gutterObserver.unobserve(old);
    if (el)
        gutterObserver.observe(el);
});
onUnmounted(() => gutterObserver.disconnect());
const gutter = computed(() => splitGutter(gutterActions.value, gutterSlots(gutterHeight.value)));
const editorEl = ref(null);
const showCausality = ref(false);
const folded = ref(false);
const installRequestedPackage = ref(null);
// Markdown cells start in preview (click to edit), except empty new ones.
const isMarkdownPreviewing = ref(props.cell.language === 'markdown' && Boolean(props.cell.source.trim()));
const renderedMarkdownSource = computed(() => {
    if (props.cell.language !== 'markdown' || !props.cell.source.trim()) {
        return '';
    }
    return renderMarkdownToHtml(props.cell.source);
});
function enterMarkdownEdit() {
    if (props.cell.language !== 'markdown')
        return;
    isMarkdownPreviewing.value = false;
    // Next tick, or the click races CodeMirror's mount/show transition.
    setTimeout(() => view.value?.focus(), 0);
}
function exitMarkdownEditOnBlur() {
    // Flush first, or the debounced edits are lost on blur.
    flushCellSource(props.cell.id);
    if (props.cell.language === 'markdown' && props.cell.source.trim()) {
        isMarkdownPreviewing.value = true;
    }
}
const { view, setDoc } = useCodemirror(editorEl, {
    initialDoc: props.cell.source,
    language: props.cell.language,
    onUpdate: (doc) => updateSource(props.cell.id, doc),
    onRun: () => emit('runAdvance', props.cell.id),
    onRerun: () => emit('rerun', props.cell.id),
    onRunInsert: () => emit('runInsert', props.cell.id),
    onEdge: (step) => {
        if (step < 0 ? props.isFirst : props.isLast)
            return false;
        emit('go', props.cell.id, step, 'edit');
        return true;
    },
    onLeave: () => selectSelf(),
});
// The cell root takes focus out of the editor (Esc): there, keys act on cells.
const cellEl = ref(null);
// By Esc or the arrows, not a click on an output: only then do keys act on cells.
const selected = ref(false);
function selectSelf() {
    selected.value = true;
    cellEl.value?.focus();
}
const editorShown = computed(() => !folded.value &&
    (props.cell.language !== 'widget' || widgetShowSource.value) &&
    props.cell.language !== 'markdown');
onUnmounted(registerCellFocus(props.cell.id, {
    edit: (at) => {
        const reveal = props.cell.language === 'markdown' && !folded.value;
        if (!reveal && !editorShown.value)
            return false;
        const place = () => {
            const v = view.value;
            if (!v)
                return;
            v.dispatch({ selection: { anchor: at === 'start' ? 0 : v.state.doc.length } });
            v.focus();
            cellEl.value?.scrollIntoView({ block: 'nearest' });
        };
        // At once when it shows, or a key typed next lands in the cell left. A markdown
        // editor shows, and a cell just added mounts, on the next tick.
        if (view.value && !(reveal && isMarkdownPreviewing.value))
            place();
        else {
            isMarkdownPreviewing.value = false;
            setTimeout(place, 0);
        }
        return true;
    },
    select: () => {
        selectSelf();
        cellEl.value?.scrollIntoView({ block: 'nearest' });
    },
}));
function onCellKeydown(e) {
    // Only on the selected cell itself: not in its editor, inputs or buttons, nor
    // behind a dialog.
    if (!selected.value || e.target !== cellEl.value || e.ctrlKey || e.metaKey || e.altKey)
        return;
    if (document.querySelector('[aria-modal="true"]'))
        return;
    const id = props.cell.id;
    const act = {
        Enter: () => (e.shiftKey ? emit('runAdvance', id) : editCell(id, 'end')),
        a: () => emit('addAbove', id),
        b: () => emit('addBelow', id),
        ArrowUp: () => emit('go', id, -1, 'select'),
        k: () => emit('go', id, -1, 'select'),
        ArrowDown: () => emit('go', id, 1, 'select'),
        j: () => emit('go', id, 1, 'select'),
    };
    const run = act[e.key.length === 1 ? e.key.toLowerCase() : e.key];
    if (!run)
        return;
    e.preventDefault();
    run();
}
watch(() => props.cell.source, (source) => {
    if (view.value && view.value.state.doc.toString() !== source) {
        setDoc(source);
    }
});
watch(() => props.cell.status, (status) => {
    if (status === 'running') {
        installRequestedPackage.value = null;
    }
});
const state = computed(() => cellState(props.cell));
// Live badge for a remote cell in flight. An async worker reports "starting"
// while its machine is provisioned, before the cell's timeout begins, and a
// dispatcher may say where a queued job stands.
const dispatchBadge = computed(() => remoteDispatchBadge({
    status: props.cell.status,
    remoteWorkerName: props.cell.remoteWorkerName,
    remoteBuildState: props.cell.remoteBuildState,
    remoteQueuePosition: props.cell.remoteQueuePosition,
    remoteQueueDetail: props.cell.remoteQueueDetail,
}));
// What the cell's inputs weigh, and while it runs, what moves onto its machine (Amber item 89).
const inputsBadge = computed(() => inputWeightBadge({
    status: props.cell.status,
    machine: props.cell.inputsMachine,
    inputs: props.cell.inputWeights,
}));
const stateInfo = computed(() => CELL_STATES[state.value]);
// Status-dot tooltip text, e.g. "stale · upstream changed".
const STALENESS_REASON_LABELS = {
    self: 'source changed',
    upstream: 'upstream changed',
    env: 'environment changed',
    external: 'input changed',
    forced: 'forced re-run',
    checking: 'checking files',
    code: 'a file it read changed',
};
const statusTitle = computed(() => {
    const reasons = props.cell.stalenessReasons;
    if (state.value === 'stale' && reasons?.length) {
        const detail = reasons.map((r) => STALENESS_REASON_LABELS[r] ?? r).join(', ');
        return `stale · ${detail}`;
    }
    return stateInfo.value.label;
});
const durationText = computed(() => durationLabel(props.cell.durationMs, props.cell.output));
const canExplainStaleness = computed(() => Boolean(props.cell.causality && (props.cell.status === 'idle' || props.cell.status === 'stale')));
const executionMethodLabel = computed(() => {
    if (!props.cell.executorName)
        return '';
    switch (props.cell.executorName) {
        case 'cached':
            return 'cached';
        case 'warm':
            return 'warm';
        case 'cold':
            return 'cold';
        case 'not_run':
            return '';
        default:
            return props.cell.executorName;
    }
});
const statusDotTitle = computed(() => cellDotTitle(statusTitle.value, {
    isLeaf: Boolean(props.cell.isLeaf),
    executionMethod: executionMethodLabel.value,
    hasRunBadge: state.value === 'cached' || state.value === 'stale',
}));
const isStale = computed(() => props.cell.status === 'stale');
// --- Streamed prompt output ----------------------------------------------
// Free text renders raw. JSON streams pretty-print the structurally complete
// prefix, falling back to a char ticker + raw tail while it is unparseable.
const streamIsStructured = computed(() => isStructuredStream(props.cell.streamBuffer ?? ''));
const streamPartialPretty = computed(() => {
    if (!streamIsStructured.value)
        return '';
    const parsed = parsePartialJson(props.cell.streamBuffer ?? '');
    return parsed === undefined ? '' : JSON.stringify(parsed, null, 2);
});
const streamCharLabel = computed(() => {
    const n = (props.cell.streamBuffer ?? '').length;
    return n >= 1000 ? `${(n / 1000).toFixed(1)}k chars` : `${n} chars`;
});
const streamTail = computed(() => {
    const buf = props.cell.streamBuffer ?? '';
    return buf.length > 120 ? `…${buf.slice(-120)}` : buf;
});
const loopProgressDone = computed(() => {
    const progress = props.cell.loopProgress;
    if (!progress)
        return false;
    if (progress.untilReached)
        return true;
    return progress.iteration >= progress.maxIter - 1;
});
const loopProgressLabel = computed(() => {
    const progress = props.cell.loopProgress;
    if (!progress)
        return '';
    // iteration is 0-based.
    const completed = progress.iteration + 1;
    return `iter ${completed}/${progress.maxIter}`;
});
const loopProgressTitle = computed(() => {
    const progress = props.cell.loopProgress;
    if (!progress)
        return '';
    const completed = progress.iteration + 1;
    const status = progress.untilReached
        ? 'loop_until fired; loop complete'
        : completed >= progress.maxIter
            ? 'reached max_iter; loop complete'
            : props.cell.status === 'running'
                ? 'loop running'
                : 'loop paused';
    const duration = typeof progress.iterDurationMs === 'number'
        ? ` · last iter ${Math.round(progress.iterDurationMs)}ms`
        : '';
    return `${status} (iter ${completed}/${progress.maxIter})${duration}`;
});
// Elapsed time for running cells: plain cells have no progress signal, so
// without it a 20-minute run looks like one that just started.
const runStartedAtMs = ref(null);
const nowMs = ref(Date.now());
let tickHandle = null;
function startTicker() {
    if (tickHandle !== null)
        return;
    nowMs.value = Date.now();
    tickHandle = window.setInterval(() => {
        nowMs.value = Date.now();
    }, 1000);
}
function stopTicker() {
    if (tickHandle !== null) {
        clearInterval(tickHandle);
        tickHandle = null;
    }
}
onUnmounted(stopTicker);
watch(() => props.cell.status, (status, prev) => {
    if (status === 'running' && prev !== 'running') {
        // Already running at mount (reload): the real start is unknown, so
        // count from first observation as a lower bound.
        runStartedAtMs.value = Date.now();
        startTicker();
    }
    else if (status !== 'running') {
        runStartedAtMs.value = null;
        stopTicker();
    }
}, { immediate: true });
function _formatElapsed(ms) {
    const secs = Math.max(0, Math.floor(ms / 1000));
    if (secs < 60)
        return `${secs}s`;
    const mins = Math.floor(secs / 60);
    const remSecs = secs % 60;
    if (mins < 60)
        return `${mins}m ${remSecs}s`;
    const hrs = Math.floor(mins / 60);
    const remMins = mins % 60;
    return `${hrs}h ${remMins}m`;
}
const runningElapsedLabel = computed(() => {
    if (props.cell.status !== 'running' || runStartedAtMs.value === null)
        return '';
    return _formatElapsed(nowMs.value - runStartedAtMs.value);
});
const runningElapsedTitle = computed(() => {
    if (!runningElapsedLabel.value)
        return '';
    return `Cell has been running for ${runningElapsedLabel.value}. Click the stop button in the gutter to cancel.`;
});
function cancelThisCell() {
    cancelCellWebSocket(props.cell.id);
}
const INCOMPLETE_EXPLANATION = "Strata can't tell what changed since the last run";
// Ready, but a file its result read without declaring it changed since. Not stale: the key
// did not move, so a plain run would serve the same result.
const changedReadsTitle = computed(() => {
    const paths = props.cell.changedReads ?? [];
    if (!paths.length || props.cell.status !== 'ready')
        return '';
    const them = paths.length === 1 ? 'it' : 'them';
    return [
        `Changed after this result read ${them}, undeclared:`,
        ...paths.map((path) => `  ${path}`),
        `Rerunning the cell reads ${them} again; a mount over ${them} keys ${them}.`,
    ].join('\n');
});
/** Causality summary for tooltip */
const causalityTooltip = computed(() => {
    const c = props.cell.causality;
    if (!c)
        return '';
    const reasons = c.details.map((d) => {
        switch (d.type) {
            case 'source_changed':
                return `source of "${d.cellName || d.cellId}" changed`;
            case 'input_changed':
                return `upstream "${d.cellName || d.cellId}" changed`;
            case 'env_changed':
                return `environment changed (${d.package || 'uv.lock'})`;
            case 'external_changed':
                return `${d.inputKind} "${d.inputName}" changed`;
            case 'identity_changed':
                return 'its connection or model changed';
            case 'unavailable':
                return `"${d.inputName || d.cellName || d.cellId}" can't be read`;
            case 'checking':
                return `checking ${d.inputKind} "${d.inputName}": its files aren't hashed yet`;
            default:
                return d.type;
        }
    });
    if (c.incomplete)
        reasons.push('there may be more');
    return reasons.join('; ') || INCOMPLETE_EXPLANATION;
});
function toggleCausality() {
    if (!canExplainStaleness.value) {
        showCausality.value = false;
        return;
    }
    showCausality.value = !showCausality.value;
}
watch(canExplainStaleness, (canExplain) => {
    if (!canExplain) {
        showCausality.value = false;
    }
});
const mountSummary = computed(() => props.cell.mounts.map((mount) => `${mount.name}:${mount.mode}`).join(', '));
const effectiveWorkerLabel = computed(() => props.cell.annotations?.worker || props.cell.worker || 'local');
const authorBadge = computed(() => authorBadgeLabel(props.cell.createdBy, props.cell.updatedBy));
// Who else on the session is on this cell, and who holds it if this tab's last
// edit was refused.
const othersHere = computed(() => othersOnCell(props.cell.id));
const lockedBy = computed(() => cellLocks.value[props.cell.id] ?? null);
const authorTooltip = computed(() => authorTitle(props.cell.createdBy, props.cell.updatedBy));
const effectiveWorkerEntry = computed(() => resolveEffectiveWorkerEntry(availableWorkers.value, effectiveWorkerLabel.value));
const effectiveWorkerHealthLabel = computed(() => {
    const entry = effectiveWorkerEntry.value;
    if (!entry || entry.backend === 'local')
        return null;
    return entry.health;
});
const effectiveWorkerTransportLabel = computed(() => {
    const entry = effectiveWorkerEntry.value;
    if (!entry || entry.backend === 'local')
        return null;
    return workerTransportLabel(entry);
});
const lastRemoteWorkerLabel = computed(() => props.cell.remoteWorkerName || null);
const lastRemoteTransportLabel = computed(() => props.cell.remoteTransport || null);
const lastRemoteBuildId = computed(() => props.cell.remoteBuildId || null);
const lastRemoteBuildState = computed(() => props.cell.remoteBuildState || null);
const lastRemoteErrorCode = computed(() => props.cell.remoteErrorCode || null);
const workerWarning = computed(() => {
    return workerWarningForEntry(effectiveWorkerEntry.value, effectiveWorkerLabel.value);
});
const remoteExecutionIssueSummary = computed(() => {
    return summarizeRemoteExecutionIssue(props.cell.output?.error || '', effectiveWorkerEntry.value, effectiveWorkerLabel.value, lastRemoteErrorCode.value, lastRemoteBuildState.value);
});
const remoteExecutionSummary = computed(() => summarizeRemoteExecutionState({
    executionMethod: props.cell.executorName,
    remoteWorkerName: lastRemoteWorkerLabel.value,
    remoteTransport: lastRemoteTransportLabel.value,
    remoteBuildState: lastRemoteBuildState.value,
    remoteErrorCode: lastRemoteErrorCode.value,
    hasError: Boolean(props.cell.output?.error),
}));
const showRemoteExecutionSummary = computed(() => Boolean(remoteExecutionSummary.value &&
    (lastRemoteWorkerLabel.value ||
        lastRemoteTransportLabel.value ||
        lastRemoteBuildId.value ||
        lastRemoteBuildState.value ||
        lastRemoteErrorCode.value ||
        props.cell.executorName === 'executor' ||
        props.cell.output?.cacheHit)));
const effectiveTimeoutLabel = computed(() => {
    const timeout = props.cell.annotations?.timeout ?? props.cell.timeout;
    return timeout == null ? null : `${timeout}s`;
});
const effectiveEnvCount = computed(() => Object.keys({
    ...props.cell.env,
    ...(props.cell.annotations?.env || {}),
}).length);
const hasAnnotationOverrides = computed(() => {
    const annotations = props.cell.annotations;
    return Boolean(annotations &&
        (annotations.mounts.length ||
            annotations.worker ||
            annotations.timeout != null ||
            Object.keys(annotations.env).length));
});
const annotationSummaryChips = computed(() => {
    const annotations = props.cell.annotations;
    if (!annotations)
        return [];
    const chips = [];
    if (annotations.worker)
        chips.push(`@worker ${annotations.worker}`);
    if (annotations.timeout != null)
        chips.push(`@timeout ${annotations.timeout}s`);
    const envCount = Object.keys(annotations.env).length;
    if (envCount)
        chips.push(`@env ${envCount}`);
    if (annotations.mounts.length)
        chips.push(`@mount ${annotations.mounts.length}`);
    return chips;
});
const visibleAnnotationSummaryChips = computed(() => annotationSummaryChips.value.slice(0, 2));
const hiddenAnnotationSummaryCount = computed(() => Math.max(0, annotationSummaryChips.value.length - visibleAnnotationSummaryChips.value.length));
const annotationSummaryTitle = computed(() => {
    if (!annotationSummaryChips.value.length) {
        return 'Source annotations override saved config';
    }
    return `Source annotations: ${annotationSummaryChips.value.join(' · ')}`;
});
const annotationDiagnostics = computed(() => props.cell.annotationDiagnostics ?? []);
const annotationDiagnosticsTitle = computed(() => annotationDiagnostics.value.map((d) => `${d.code}: ${d.message}`).join('\n'));
// The last run's findings share the pill: what it read undeclared, what it mutated.
const runDiagnostics = computed(() => props.cell.runDiagnostics ?? []);
// An info finding (a subprocess the audit cannot see into) is a note, not a warning.
const runWarnings = computed(() => runDiagnostics.value.filter((d) => d.severity !== 'info'));
const runNotesOnly = computed(() => !annotationDiagnostics.value.length && !runWarnings.value.length);
const diagnosticsLabel = computed(() => {
    const ofSource = annotationDiagnostics.value.length;
    const warnings = runWarnings.value.length;
    const notes = runDiagnostics.value.length - warnings;
    const n = ofSource + warnings + notes;
    const plural = (count, noun) => (count === 1 ? `1 ${noun}` : `${count} ${noun}s`);
    if (!n)
        return '';
    if (!warnings && !notes)
        return plural(n, 'annotation issue');
    if (!ofSource) {
        return [warnings && plural(warnings, 'run warning'), notes && plural(notes, 'run note')]
            .filter(Boolean)
            .join(', ');
    }
    return `${n} issues`;
});
const diagnosticsTitle = computed(() => [...annotationDiagnostics.value, ...runDiagnostics.value]
    .map((d) => `${d.code}: ${d.message}`)
    .join('\n'));
// Module-cell tooltip: the symbols downstream cells can reference.
const moduleExportsTitle = computed(() => {
    const exports = props.cell.moduleExports;
    if (!exports?.length) {
        return 'Module cell: downstream cells can reference its definitions.';
    }
    const lines = exports.map((e) => `  ${e.kind} ${e.name}`).join('\n');
    return `Module cell. Downstream cells can reference:\n${lines}`;
});
const installTargetPackage = computed(() => installRequestedPackage.value || props.cell.suggestInstall || null);
// Both ``add`` (``uv add``) and ``r_add`` (``renv::install``).
function isInstallAction(action) {
    return action === 'add' || action === 'r_add';
}
const installInProgress = computed(() => {
    return (environmentMutationActive.value &&
        isInstallAction(environmentOperation.value?.action) &&
        normalizePackageName(environmentOperation.value?.packageName) ===
            normalizePackageName(installTargetPackage.value));
});
async function installSuggestedPackage() {
    const pkg = props.cell.suggestInstall;
    if (!pkg || installInProgress.value)
        return;
    installRequestedPackage.value = pkg;
    // Python -> ``uv add``, R -> ``renv::install`` + snapshot.
    if (props.cell.suggestInstallLanguage === 'r') {
        await addRPackageAction(pkg);
    }
    else {
        await addDependencyAction(pkg);
    }
}
const outputExpanded = ref(false);
const COMPACT_LINE_LIMIT = 10;
function isLongText(text) {
    if (!text)
        return false;
    return text.split('\n').length > COMPACT_LINE_LIMIT || text.length > 800;
}
function compactText(text) {
    const lines = text.split('\n');
    if (lines.length <= COMPACT_LINE_LIMIT && text.length <= 800)
        return text;
    return lines.slice(0, COMPACT_LINE_LIMIT).join('\n');
}
function overflowSummary(text) {
    const totalLines = text.split('\n').length;
    const hidden = totalLines - COMPACT_LINE_LIMIT;
    return hidden > 0 ? `${hidden} more lines` : 'more';
}
/** Lightweight JSON syntax highlighting via regex → colored spans. */
function highlightJson(text) {
    return text
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/("(?:\\.|[^"\\])*")\s*:/g, '<span class="json-key">$1</span>:')
        .replace(/:\s*("(?:\\.|[^"\\])*")/g, ': <span class="json-string">$1</span>')
        .replace(/:\s*(-?\d+\.?\d*(?:[eE][+-]?\d+)?)/g, ': <span class="json-number">$1</span>')
        .replace(/:\s*(true|false|null)\b/g, ': <span class="json-bool">$1</span>');
}
function isJsonLike(text) {
    const trimmed = text.trimStart();
    return trimmed.startsWith('{') || trimmed.startsWith('[');
}
/** Console text for a cell: stdout, then stderr. */
function cellConsoleText(cell) {
    const stdout = cell.consoleStdout ?? '';
    const stderr = cell.consoleStderr ?? '';
    if (stdout && stderr)
        return `${stdout}\n${stderr}`;
    return stdout || stderr;
}
/** Format scalar output for display */
function formatScalar(scalar) {
    if (scalar === null || scalar === undefined)
        return 'None';
    if (typeof scalar === 'object') {
        return JSON.stringify(scalar, null, 2);
    }
    return String(scalar);
}
const visibleOutputs = computed(() => {
    if (props.cell.displayOutputs?.length) {
        return props.cell.displayOutputs;
    }
    return props.cell.output ? [props.cell.output] : [];
});
function renderedMarkdownOutput(output) {
    if (output.contentType !== 'text/markdown' || !output.markdownText) {
        return '';
    }
    return renderMarkdownToHtml(output.markdownText);
}
function outputKey(output, index) {
    return `${index}:${output.artifactUri || output.contentType}`;
}
const __VLS_ctx = {
    ...{},
    ...{},
    ...{},
    ...{},
};
let __VLS_components;
let __VLS_intrinsics;
let __VLS_directives;
void __VLS_ctx, __VLS_components, __VLS_intrinsics, __VLS_directives;
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    selected: {},
    stateInfo: {},
    state: {},
    gutter: {},
    variantGroup: {},
    variantSelectedCellId: {},
    isSweepVariant: {},
    connected: {},
    reads: {},
    notebook: {},
    authorBadge: {},
    dispatchBadge: {},
    inputsBadge: {},
    effectiveWorkerTransportLabel: {},
    effectiveWorkerHealthLabel: {},
    workerWarning: {},
    effectiveTimeoutLabel: {},
    effectiveEnvCount: {},
    hasAnnotationOverrides: {},
    hiddenAnnotationSummaryCount: {},
    diagnosticsLabel: {},
    annotationDiagnostics: {},
    runWarnings: {},
    runNotesOnly: {},
    loopProgressLabel: {},
    loopProgressDone: {},
    testBadge: {},
    durationText: {},
    changedReadsTitle: {},
    canExplainStaleness: {},
    folded: {},
    showRemoteExecutionSummary: {},
    remoteExecutionSummary: {},
    lastRemoteWorkerLabel: {},
    lastRemoteTransportLabel: {},
    lastRemoteBuildId: {},
    lastRemoteBuildState: {},
    lastRemoteErrorCode: {},
    showCausality: {},
    isMarkdownPreviewing: {},
    renderedMarkdownSource: {},
    widgetShowSource: {},
    lockedBy: {},
    streamIsStructured: {},
    streamPartialPretty: {},
    isStale: {},
    outputExpanded: {},
    remoteExecutionIssueSummary: {},
    isInspecting: {},
    installInProgress: {},
    visibleOutputs: {},
    notebookId: {},
    isTesting: {},
    showCheckpoints: {},
});
const __VLS_template = () => {
    const { selected, stateInfo, state, gutter, variantGroup, variantSelectedCellId, isSweepVariant, connected, reads, notebook, authorBadge, dispatchBadge, inputsBadge, effectiveWorkerTransportLabel, effectiveWorkerHealthLabel, workerWarning, effectiveTimeoutLabel, effectiveEnvCount, hasAnnotationOverrides, hiddenAnnotationSummaryCount, diagnosticsLabel, annotationDiagnostics, runWarnings, runNotesOnly, loopProgressLabel, loopProgressDone, testBadge, durationText, changedReadsTitle, canExplainStaleness, folded, showRemoteExecutionSummary, remoteExecutionSummary, lastRemoteWorkerLabel, lastRemoteTransportLabel, lastRemoteBuildId, lastRemoteBuildState, lastRemoteErrorCode, showCausality, isMarkdownPreviewing, renderedMarkdownSource, widgetShowSource, lockedBy, streamIsStructured, streamPartialPretty, isStale, outputExpanded, remoteExecutionIssueSummary, isInspecting, installInProgress, visibleOutputs, notebookId, isTesting, showCheckpoints } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['state-running']} */ ;
    /** @type {__VLS_StyleScopedClasses['status-dot']} */ ;
    /** @type {__VLS_StyleScopedClasses['state-dispatching']} */ ;
    /** @type {__VLS_StyleScopedClasses['status-dot']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-folded-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-prompt']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-lang']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
    /** @type {__VLS_StyleScopedClasses['variant-tab']} */ ;
    /** @type {__VLS_StyleScopedClasses['variant-tab']} */ ;
    /** @type {__VLS_StyleScopedClasses['active']} */ ;
    /** @type {__VLS_StyleScopedClasses['variant-tab-add']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-lang']} */ ;
    /** @type {__VLS_StyleScopedClasses['loop-progress-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['loop-progress-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['variant-progress-chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['cancel-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-health-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['tone-success']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['tone-warning']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
    /** @type {__VLS_StyleScopedClasses['tone-error']} */ ;
    /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
    /** @type {__VLS_StyleScopedClasses['annotation-diagnostic-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['annotation-diagnostic-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['causality-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-meta-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-meta-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['causality-detail']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-stream']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-console']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-source-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-source-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-block']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-error-inspect']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-error-full']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-error-full']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-error-detail']} */ ;
    /** @type {__VLS_StyleScopedClasses['suggest-install']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-install']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-install']} */ ;
    /** @type {__VLS_StyleScopedClasses['install-complete-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-image']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-scalar']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-scalar']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-scalar']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-scalar']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['output-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onKeydown: (onCellKeydown) },
        ...{ onBlur: (...[$event]) => {
                void $event;
                return (selected.value = false);
                // @ts-ignore
                [selected,];
            } },
        ...{ class: "cell" },
        ...{ class: ([
                `state-${state.value}`,
                {
                    'cell-prompt': __VLS_ctx.cell.language === 'prompt',
                    'cell-markdown': __VLS_ctx.cell.language === 'markdown',
                    selected: selected.value,
                },
            ]) },
        'data-testid': "notebook-cell",
        'data-cell-id': (__VLS_ctx.cell.id),
        ref: "cellEl",
        tabindex: "-1",
    });
    /** @type {__VLS_StyleScopedClasses['cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['selected']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-prompt']} */ ;
    /** @type {__VLS_StyleScopedClasses['cell-markdown']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "gutterEl",
        ...{ class: "cell-gutter" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-gutter']} */ ;
    if (__VLS_ctx.cell.language !== 'markdown') {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "status-dot" },
            role: "img",
            'aria-label': (stateInfo.value.label),
            title: (__VLS_unwrap(statusDotTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['status-dot']} */ ;
        const __VLS_0 = (stateInfo.value.icon);
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({
            // @ts-ignore
            fill: (state.value === 'ready' ? 'currentColor' : 'none'),
        }));
        const __VLS_2 = __VLS_1({
            fill: (state.value === 'ready' ? 'currentColor' : 'none'),
        }, ...__VLS_functionalComponentArgsRest(__VLS_1));
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-actions']} */ ;
    const __VLS_5 = __VLS_tryAsConstant((gutter.value.shown));
    for (const [action] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (action.run) },
            key: (action.key),
            ...{ class: ([action.cls, { active: action.active }]) },
            title: (action.title),
            'aria-label': (action.label),
            'data-testid': (action.testid),
            disabled: (action.disabled),
        });
        /** @type {__VLS_StyleScopedClasses['active']} */ ;
        const __VLS_6 = (action.icon);
        // @ts-ignore
        const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({
            // @ts-ignore
            fill: (action.fill ? 'currentColor' : 'none'),
        }));
        const __VLS_8 = __VLS_7({
            fill: (action.fill ? 'currentColor' : 'none'),
        }, ...__VLS_functionalComponentArgsRest(__VLS_7));
        // @ts-ignore
        [selected, state, state, cell, cell, cell, cell, stateInfo, stateInfo, statusDotTitle, gutter,];
    }
    if (gutter.value.more.length) {
        const __VLS_11 = OverflowMenu || OverflowMenu;
        // @ts-ignore
        const __VLS_12 = __VLS_asFunctionalComponent1(__VLS_11, new {}({
            // @ts-ignore
            variant: "gutter",
            // @ts-ignore
            testid: "cell-more-actions",
            // @ts-ignore
            active: (gutter.value.more.some((action) => action.active)),
        }));
        const __VLS_13 = __VLS_12({
            variant: "gutter",
            testid: "cell-more-actions",
            active: (gutter.value.more.some((action) => action.active)),
        }, ...__VLS_functionalComponentArgsRest(__VLS_12));
        var __VLS_14;
        const { default: __VLS_16 } = __VLS_nonNull(__VLS_14.slots);
        const __VLS_17 = __VLS_tryAsConstant((gutter.value.more));
        for (const [action] of __VLS_vFor(__VLS_nonNull(__VLS_17))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (action.run) },
                key: (action.key),
                ...{ class: "overflow-item" },
                ...{ class: ({ 'overflow-item-active': action.active }) },
                role: "menuitem",
                title: (action.title),
                'data-testid': (action.testid),
                disabled: (action.disabled),
            });
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            /** @type {__VLS_StyleScopedClasses['overflow-item-active']} */ ;
            const __VLS_18 = (action.icon);
            // @ts-ignore
            const __VLS_19 = __VLS_asFunctionalComponent1(__VLS_18, new {}({
                // @ts-ignore
                fill: (action.fill ? 'currentColor' : 'none'),
            }));
            const __VLS_20 = __VLS_19({
                fill: (action.fill ? 'currentColor' : 'none'),
            }, ...__VLS_functionalComponentArgsRest(__VLS_19));
            (action.label);
            // @ts-ignore
            [gutter, gutter, gutter,];
        }
        // @ts-ignore
        [];
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-body" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-body']} */ ;
    if (variantGroup.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "variant-tabs" },
            'data-testid': "variant-tabs",
        });
        /** @type {__VLS_StyleScopedClasses['variant-tabs']} */ ;
        const __VLS_23 = __VLS_tryAsConstant((variantGroup.value.members));
        for (const [member] of __VLS_vFor(__VLS_nonNull(__VLS_23))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(variantGroup.value))
                            throw 0;
                        return (onVariantTabClick(member));
                        // @ts-ignore
                        [variantGroup, variantGroup,];
                    } },
                key: (member.cellId),
                ...{ class: "variant-tab" },
                ...{ class: ({ active: member.cellId === variantSelectedCellId.value }) },
                title: (isSweepVariant.value
                    ? `Show ${member.name} (all variants run in sweep mode)`
                    : member.cellId === variantSelectedCellId.value
                        ? `Active variant: ${member.name}`
                        : `Switch to ${member.name}`),
                'data-variant-name': (member.name),
            });
            /** @type {__VLS_StyleScopedClasses['variant-tab']} */ ;
            /** @type {__VLS_StyleScopedClasses['active']} */ ;
            (member.name);
            // @ts-ignore
            [variantSelectedCellId, variantSelectedCellId, isSweepVariant,];
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(variantGroup.value))
                        throw 0;
                    return (__VLS_unwrap(addVariant, {})[0](variantGroup.value.group));
                    // @ts-ignore
                    [variantGroup, addVariant,];
                } },
            ...{ class: "variant-tab variant-tab-add" },
            title: "Add a new variant (clones the active one)",
            'data-testid': "variant-tab-add",
        });
        /** @type {__VLS_StyleScopedClasses['variant-tab']} */ ;
        /** @type {__VLS_StyleScopedClasses['variant-tab-add']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "variant-group-label" },
            title: (`Variant group: ${variantGroup.value.group}`),
        });
        /** @type {__VLS_StyleScopedClasses['variant-group-label']} */ ;
        (variantGroup.value.group);
        if (isSweepVariant.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "variant-sweep-badge" },
                'data-testid': "variant-sweep-badge",
                title: "Sweep mode: every variant runs; downstream cells receive a {variant: value} dict",
            });
            /** @type {__VLS_StyleScopedClasses['variant-sweep-badge']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "variant-group-rollup" },
                'data-testid': "variant-group-rollup",
                title: (`${__VLS_unwrap(variantGroupReadyCount, {})[0]} of ${variantGroup.value.members.length} variants ready`),
            });
            /** @type {__VLS_StyleScopedClasses['variant-group-rollup']} */ ;
            (__VLS_unwrap(variantGroupReadyCount, {})[0]);
            (variantGroup.value.members.length);
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (runVariantGroup) },
                ...{ class: "variant-tab variant-run-all" },
                'data-testid': "variant-run-all",
                title: "Run all variants in this group",
                disabled: (!connected.value || __VLS_unwrap(environmentMutationActive, {})[0]),
            });
            /** @type {__VLS_StyleScopedClasses['variant-tab']} */ ;
            /** @type {__VLS_StyleScopedClasses['variant-run-all']} */ ;
            let __VLS_24;
            /** @ts-ignore @type { | typeof Play} */
            Play;
            // @ts-ignore
            const __VLS_25 = __VLS_asFunctionalComponent1(__VLS_24, new {}({
                // @ts-ignore
                fill: "currentColor",
            }));
            const __VLS_26 = __VLS_25({
                fill: "currentColor",
            }, ...__VLS_functionalComponentArgsRest(__VLS_25));
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-meta" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-meta']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-meta-row" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-meta-row']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-meta-main" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-meta-main']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "cell-lang" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-lang']} */ ;
    (__VLS_ctx.cell.language);
    if (__VLS_ctx.cell.annotations?.name) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "name-badge" },
            title: (`Cell name: ${__VLS_ctx.cell.annotations.name}`),
        });
        /** @type {__VLS_StyleScopedClasses['name-badge']} */ ;
        (__VLS_ctx.cell.annotations.name);
    }
    if (__VLS_ctx.cell.defines.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "cell-vars" },
        });
        /** @type {__VLS_StyleScopedClasses['cell-vars']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (__VLS_ctx.cell.defines.join(', '));
    }
    if (__VLS_ctx.cell.shadowWarnings && __VLS_ctx.cell.shadowWarnings.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "shadow-badge" },
            title: (__VLS_ctx.cell.shadowWarnings.join('\n')),
        });
        /** @type {__VLS_StyleScopedClasses['shadow-badge']} */ ;
    }
    if (reads.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "cell-vars" },
        });
        /** @type {__VLS_StyleScopedClasses['cell-vars']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (reads.value.join(', '));
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-meta-runtime" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-meta-runtime']} */ ;
    if (__VLS_unwrap(showsWorkerBadge, {})[0](__VLS_ctx.cell, notebook.value.worker)) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "worker-badge" },
            title: (`Worker: ${__VLS_unwrap(effectiveWorkerLabel, {})[0]}`),
        });
        /** @type {__VLS_StyleScopedClasses['worker-badge']} */ ;
        (__VLS_unwrap(effectiveWorkerLabel, {})[0]);
    }
    if (authorBadge.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "author-badge" },
            title: (__VLS_unwrap(authorTooltip, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['author-badge']} */ ;
        (authorBadge.value);
    }
    const __VLS_29 = __VLS_tryAsConstant((__VLS_unwrap(othersHere, {})[0]));
    for (const [who] of __VLS_vFor(__VLS_nonNull(__VLS_29))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            key: (who),
            ...{ class: "presence-badge" },
            'data-testid': "presence-badge",
            title: (`${who} is on this cell`),
        });
        /** @type {__VLS_StyleScopedClasses['presence-badge']} */ ;
        (who);
        // @ts-ignore
        [cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, variantGroup, variantGroup, variantGroup, variantGroup, isSweepVariant, variantGroupReadyCount, variantGroupReadyCount, connected, environmentMutationActive, reads, reads, showsWorkerBadge, notebook, effectiveWorkerLabel, effectiveWorkerLabel, authorBadge, authorBadge, authorTooltip, othersHere,];
    }
    if (dispatchBadge.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "state-badge dispatch-badge" },
            title: (dispatchBadge.value.title),
        });
        /** @type {__VLS_StyleScopedClasses['state-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['dispatch-badge']} */ ;
        let __VLS_30;
        /** @ts-ignore @type { | typeof Send} */
        Send;
        // @ts-ignore
        const __VLS_31 = __VLS_asFunctionalComponent1(__VLS_30, new {}({}));
        const __VLS_32 = __VLS_31({}, ...__VLS_functionalComponentArgsRest(__VLS_31));
        (dispatchBadge.value.label);
    }
    if (inputsBadge.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "inputs-badge" },
            title: (inputsBadge.value.title),
        });
        /** @type {__VLS_StyleScopedClasses['inputs-badge']} */ ;
        (inputsBadge.value.label);
    }
    if (effectiveWorkerTransportLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "worker-transport-badge" },
            title: (`Remote worker transport: ${effectiveWorkerTransportLabel.value}`),
        });
        /** @type {__VLS_StyleScopedClasses['worker-transport-badge']} */ ;
        (effectiveWorkerTransportLabel.value);
    }
    if (effectiveWorkerHealthLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "worker-health-badge" },
            ...{ class: ({ warning: workerWarning.value }) },
            title: (workerWarning.value || `Worker health: ${effectiveWorkerHealthLabel.value}`),
        });
        /** @type {__VLS_StyleScopedClasses['worker-health-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['warning']} */ ;
        (workerWarning.value ? 'attention' : effectiveWorkerHealthLabel.value);
    }
    if (__VLS_ctx.cell.mounts.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "mount-badge" },
            title: (__VLS_unwrap(mountSummary, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['mount-badge']} */ ;
        (__VLS_ctx.cell.mounts.length);
    }
    if (effectiveTimeoutLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "timeout-badge" },
            title: (`Timeout: ${effectiveTimeoutLabel.value}`),
        });
        /** @type {__VLS_StyleScopedClasses['timeout-badge']} */ ;
        (effectiveTimeoutLabel.value);
    }
    if (effectiveEnvCount.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-badge" },
            title: (`${effectiveEnvCount.value} env vars`),
        });
        /** @type {__VLS_StyleScopedClasses['env-badge']} */ ;
        (effectiveEnvCount.value);
    }
    if (hasAnnotationOverrides.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "annotation-badge" },
            title: (__VLS_unwrap(annotationSummaryTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['annotation-badge']} */ ;
    }
    const __VLS_35 = __VLS_tryAsConstant((__VLS_unwrap(visibleAnnotationSummaryChips, {})[0]));
    for (const [chip] of __VLS_vFor(__VLS_nonNull(__VLS_35))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            key: (chip),
            ...{ class: "annotation-summary-chip" },
            title: (__VLS_unwrap(annotationSummaryTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['annotation-summary-chip']} */ ;
        (chip);
        // @ts-ignore
        [cell, cell, dispatchBadge, dispatchBadge, dispatchBadge, inputsBadge, inputsBadge, inputsBadge, effectiveWorkerTransportLabel, effectiveWorkerTransportLabel, effectiveWorkerTransportLabel, effectiveWorkerHealthLabel, effectiveWorkerHealthLabel, effectiveWorkerHealthLabel, workerWarning, workerWarning, workerWarning, mountSummary, effectiveTimeoutLabel, effectiveTimeoutLabel, effectiveTimeoutLabel, effectiveEnvCount, effectiveEnvCount, effectiveEnvCount, hasAnnotationOverrides, annotationSummaryTitle, annotationSummaryTitle, visibleAnnotationSummaryChips,];
    }
    if (hiddenAnnotationSummaryCount.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "annotation-summary-chip" },
            title: (__VLS_unwrap(annotationSummaryTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['annotation-summary-chip']} */ ;
        (hiddenAnnotationSummaryCount.value);
    }
    if (diagnosticsLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "annotation-diagnostic-badge" },
            ...{ class: ({
                    'run-only': !annotationDiagnostics.value.length && runWarnings.value.length,
                    'run-notes': runNotesOnly.value,
                }) },
            title: (__VLS_unwrap(diagnosticsTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['annotation-diagnostic-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['run-only']} */ ;
        /** @type {__VLS_StyleScopedClasses['run-notes']} */ ;
        if (runNotesOnly.value) {
            let __VLS_36;
            /** @ts-ignore @type { | typeof Info} */
            Info;
            // @ts-ignore
            const __VLS_37 = __VLS_asFunctionalComponent1(__VLS_36, new {}({}));
            const __VLS_38 = __VLS_37({}, ...__VLS_functionalComponentArgsRest(__VLS_37));
        }
        else {
            let __VLS_41;
            /** @ts-ignore @type { | typeof TriangleAlert} */
            TriangleAlert;
            // @ts-ignore
            const __VLS_42 = __VLS_asFunctionalComponent1(__VLS_41, new {}({}));
            const __VLS_43 = __VLS_42({}, ...__VLS_functionalComponentArgsRest(__VLS_42));
        }
        (diagnosticsLabel.value);
    }
    if (__VLS_ctx.cell.isModuleCell) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "module-cell-badge" },
            title: (__VLS_unwrap(moduleExportsTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['module-cell-badge']} */ ;
    }
    if (loopProgressLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "loop-progress-badge" },
            ...{ class: ({
                    running: __VLS_ctx.cell.status === 'running',
                    done: loopProgressDone.value,
                }) },
            title: (__VLS_unwrap(loopProgressTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['loop-progress-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['running']} */ ;
        /** @type {__VLS_StyleScopedClasses['done']} */ ;
        if (__VLS_ctx.cell.status === 'running' && !loopProgressDone.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "loop-spinner" },
                'aria-hidden': "true",
            });
            /** @type {__VLS_StyleScopedClasses['loop-spinner']} */ ;
        }
        let __VLS_46;
        /** @ts-ignore @type { | typeof RotateCw} */
        RotateCw;
        // @ts-ignore
        const __VLS_47 = __VLS_asFunctionalComponent1(__VLS_46, new {}({}));
        const __VLS_48 = __VLS_47({}, ...__VLS_functionalComponentArgsRest(__VLS_47));
        (loopProgressLabel.value);
    }
    const __VLS_51 = __VLS_tryAsConstant((__VLS_ctx.cell.mountProgress));
    for (const [progress, mount] of __VLS_vFor(__VLS_nonNull(__VLS_51))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            key: (`hash-${mount}`),
            ...{ class: "loop-progress-badge running" },
            title: (`Hashing the files of mount ${mount} to key the cell`),
        });
        /** @type {__VLS_StyleScopedClasses['loop-progress-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['running']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "loop-spinner" },
            'aria-hidden': "true",
        });
        /** @type {__VLS_StyleScopedClasses['loop-spinner']} */ ;
        (__VLS_unwrap(mountProgressLabel, {})[0](String(mount), progress));
        // @ts-ignore
        [cell, cell, cell, cell, annotationSummaryTitle, hiddenAnnotationSummaryCount, hiddenAnnotationSummaryCount, diagnosticsLabel, diagnosticsLabel, annotationDiagnostics, runWarnings, runNotesOnly, runNotesOnly, diagnosticsTitle, moduleExportsTitle, loopProgressLabel, loopProgressLabel, loopProgressDone, loopProgressDone, loopProgressTitle, mountProgressLabel,];
    }
    const __VLS_52 = __VLS_tryAsConstant((__VLS_ctx.cell.variantProgress));
    for (const [v] of __VLS_vFor(__VLS_nonNull(__VLS_52))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            key: (v.variant),
            ...{ class: "variant-progress-chip" },
            ...{ class: ({ failed: !v.success }) },
            title: (v.error
                ? `${v.variant} failed: ${v.error}`
                : `variant ${v.variant} (${v.index + 1}/${v.total})` +
                    (typeof v.durationMs === 'number' ? ` · ${Math.round(v.durationMs)}ms` : '')),
            'data-testid': "variant-progress-chip",
        });
        /** @type {__VLS_StyleScopedClasses['variant-progress-chip']} */ ;
        /** @type {__VLS_StyleScopedClasses['failed']} */ ;
        if (v.success) {
            let __VLS_53;
            /** @ts-ignore @type { | typeof Check} */
            Check;
            // @ts-ignore
            const __VLS_54 = __VLS_asFunctionalComponent1(__VLS_53, new {}({}));
            const __VLS_55 = __VLS_54({}, ...__VLS_functionalComponentArgsRest(__VLS_54));
        }
        else {
            let __VLS_58;
            /** @ts-ignore @type { | typeof X} */
            X;
            // @ts-ignore
            const __VLS_59 = __VLS_asFunctionalComponent1(__VLS_58, new {}({}));
            const __VLS_60 = __VLS_59({}, ...__VLS_functionalComponentArgsRest(__VLS_59));
        }
        (v.variant);
        // @ts-ignore
        [cell,];
    }
    if (__VLS_ctx.cell.status === 'running' && !loopProgressLabel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "state-badge running-badge" },
            'data-testid': "running-elapsed",
            title: (__VLS_unwrap(runningElapsedTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['state-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['running-badge']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "running-spinner" },
            'aria-hidden': "true",
        });
        /** @type {__VLS_StyleScopedClasses['running-spinner']} */ ;
        (__VLS_unwrap(runningElapsedLabel, {})[0]);
    }
    if (state.value === 'cached') {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "state-badge" },
            title: (__VLS_unwrap(cacheBadgeTitle, {})[0](__VLS_ctx.cell.output?.cacheLoadMs)),
        });
        /** @type {__VLS_StyleScopedClasses['state-badge']} */ ;
        let __VLS_63;
        /** @ts-ignore @type { | typeof Zap} */
        Zap;
        // @ts-ignore
        const __VLS_64 = __VLS_asFunctionalComponent1(__VLS_63, new {}({}));
        const __VLS_65 = __VLS_64({}, ...__VLS_functionalComponentArgsRest(__VLS_64));
        (__VLS_unwrap(cacheBadgeLabel, {})[0](__VLS_ctx.cell.output?.cacheSavedMs, __VLS_ctx.cell.output?.cacheLoadMs));
    }
    else if (['queued', 'stale', 'error', 'blocked'].includes(state.value)) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "state-badge" },
            title: (state.value === 'blocked' ? __VLS_unwrap(annotationDiagnosticsTitle, {})[0] : __VLS_unwrap(statusTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['state-badge']} */ ;
        const __VLS_68 = (stateInfo.value.icon);
        // @ts-ignore
        const __VLS_69 = __VLS_asFunctionalComponent1(__VLS_68, new {}({}));
        const __VLS_70 = __VLS_69({}, ...__VLS_functionalComponentArgsRest(__VLS_69));
        (stateInfo.value.label);
    }
    if (testBadge.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(testBadge.value))
                        throw 0;
                    return (__VLS_unwrap(toggleTests, {})[0](__VLS_ctx.cell.id));
                    // @ts-ignore
                    [state, state, state, cell, cell, cell, cell, cell, stateInfo, stateInfo, loopProgressLabel, runningElapsedTitle, runningElapsedLabel, cacheBadgeTitle, cacheBadgeLabel, annotationDiagnosticsTitle, statusTitle, testBadge, toggleTests,];
                } },
            ...{ class: "tests-badge" },
            ...{ class: (`tests-badge--${testBadge.value.cls}`) },
            title: (testBadge.value.title),
        });
        /** @type {__VLS_StyleScopedClasses['tests-badge']} */ ;
        (testBadge.value.text);
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "cell-meta-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['cell-meta-actions']} */ ;
    if (durationText.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "duration" },
        });
        /** @type {__VLS_StyleScopedClasses['duration']} */ ;
        (durationText.value);
    }
    if (changedReadsTitle.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "changed-reads-badge" },
            title: (changedReadsTitle.value),
        });
        /** @type {__VLS_StyleScopedClasses['changed-reads-badge']} */ ;
    }
    if (canExplainStaleness.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (toggleCausality) },
            ...{ class: "causality-btn" },
            title: (__VLS_unwrap(causalityTooltip, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['causality-btn']} */ ;
    }
    if (!folded.value && showRemoteExecutionSummary.value && remoteExecutionSummary.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "remote-execution-summary" },
            ...{ class: (`tone-${remoteExecutionSummary.value.tone}`) },
        });
        /** @type {__VLS_StyleScopedClasses['remote-execution-summary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "remote-execution-label" },
        });
        /** @type {__VLS_StyleScopedClasses['remote-execution-label']} */ ;
        (remoteExecutionSummary.value.label);
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "remote-execution-detail" },
        });
        /** @type {__VLS_StyleScopedClasses['remote-execution-detail']} */ ;
        (remoteExecutionSummary.value.detail);
        if (lastRemoteWorkerLabel.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (lastRemoteWorkerLabel.value);
        }
        if (lastRemoteTransportLabel.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (lastRemoteTransportLabel.value);
        }
        if (lastRemoteBuildId.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (lastRemoteBuildId.value);
        }
        if (lastRemoteBuildState.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (lastRemoteBuildState.value);
        }
        if (lastRemoteErrorCode.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (lastRemoteErrorCode.value);
        }
        if (effectiveWorkerHealthLabel.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "remote-execution-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['remote-execution-pill']} */ ;
            (effectiveWorkerHealthLabel.value);
        }
    }
    if (showCausality.value && canExplainStaleness.value && __VLS_ctx.cell.causality) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "causality-panel" },
        });
        /** @type {__VLS_StyleScopedClasses['causality-panel']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "causality-header" },
        });
        /** @type {__VLS_StyleScopedClasses['causality-header']} */ ;
        if (__VLS_ctx.cell.causality.details.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "causality-reason" },
            });
            /** @type {__VLS_StyleScopedClasses['causality-reason']} */ ;
            (__VLS_ctx.cell.causality.reason);
        }
        else {
            (__VLS_unwrap(INCOMPLETE_EXPLANATION, {})[0]);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
            ...{ class: "causality-details" },
        });
        /** @type {__VLS_StyleScopedClasses['causality-details']} */ ;
        const __VLS_73 = __VLS_tryAsConstant((__VLS_ctx.cell.causality.details));
        for (const [detail, i] of __VLS_vFor(__VLS_nonNull(__VLS_73))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                key: (i),
                ...{ class: "causality-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['causality-detail']} */ ;
            if (detail.type === 'source_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_74;
                /** @ts-ignore @type { | typeof Pencil} */
                Pencil;
                // @ts-ignore
                const __VLS_75 = __VLS_asFunctionalComponent1(__VLS_74, new {}({}));
                const __VLS_76 = __VLS_75({}, ...__VLS_functionalComponentArgsRest(__VLS_75));
            }
            else if (detail.type === 'input_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_79;
                /** @ts-ignore @type { | typeof ArrowUp} */
                ArrowUp;
                // @ts-ignore
                const __VLS_80 = __VLS_asFunctionalComponent1(__VLS_79, new {}({}));
                const __VLS_81 = __VLS_80({}, ...__VLS_functionalComponentArgsRest(__VLS_80));
            }
            else if (detail.type === 'external_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_84;
                /** @ts-ignore @type { | typeof ArrowRightToLine} */
                ArrowRightToLine;
                // @ts-ignore
                const __VLS_85 = __VLS_asFunctionalComponent1(__VLS_84, new {}({}));
                const __VLS_86 = __VLS_85({}, ...__VLS_functionalComponentArgsRest(__VLS_85));
            }
            else if (detail.type === 'unavailable') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_89;
                /** @ts-ignore @type { | typeof TriangleAlert} */
                TriangleAlert;
                // @ts-ignore
                const __VLS_90 = __VLS_asFunctionalComponent1(__VLS_89, new {}({}));
                const __VLS_91 = __VLS_90({}, ...__VLS_functionalComponentArgsRest(__VLS_90));
            }
            else if (detail.type === 'checking') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_94;
                /** @ts-ignore @type { | typeof Hourglass} */
                Hourglass;
                // @ts-ignore
                const __VLS_95 = __VLS_asFunctionalComponent1(__VLS_94, new {}({}));
                const __VLS_96 = __VLS_95({}, ...__VLS_functionalComponentArgsRest(__VLS_95));
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-icon" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-icon']} */ ;
                let __VLS_99;
                /** @ts-ignore @type { | typeof Settings} */
                Settings;
                // @ts-ignore
                const __VLS_100 = __VLS_asFunctionalComponent1(__VLS_99, new {}({}));
                const __VLS_101 = __VLS_100({}, ...__VLS_functionalComponentArgsRest(__VLS_100));
            }
            if (detail.type === 'source_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (detail.cellName || detail.cellId);
            }
            else if (detail.type === 'input_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (detail.cellName || detail.cellId);
            }
            else if (detail.type === 'external_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (detail.inputKind);
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (detail.inputName);
            }
            else if (detail.type === 'identity_changed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
            }
            else if (detail.type === 'unavailable') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (detail.inputName || detail.cellName || detail.cellId);
            }
            else if (detail.type === 'checking') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (detail.inputKind);
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (detail.inputName);
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                if (detail.package) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                    (detail.package);
                }
            }
            // @ts-ignore
            [cell, cell, cell, cell, effectiveWorkerHealthLabel, effectiveWorkerHealthLabel, testBadge, testBadge, testBadge, durationText, durationText, changedReadsTitle, changedReadsTitle, canExplainStaleness, canExplainStaleness, causalityTooltip, folded, showRemoteExecutionSummary, remoteExecutionSummary, remoteExecutionSummary, remoteExecutionSummary, remoteExecutionSummary, lastRemoteWorkerLabel, lastRemoteWorkerLabel, lastRemoteTransportLabel, lastRemoteTransportLabel, lastRemoteBuildId, lastRemoteBuildId, lastRemoteBuildState, lastRemoteBuildState, lastRemoteErrorCode, lastRemoteErrorCode, showCausality, INCOMPLETE_EXPLANATION,];
        }
        if (__VLS_ctx.cell.causality.incomplete && __VLS_ctx.cell.causality.details.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "causality-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['causality-detail']} */ ;
        }
    }
    if (folded.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(folded.value))
                        throw 0;
                    return (folded.value = false);
                    // @ts-ignore
                    [cell, cell, folded, folded,];
                } },
            ...{ class: "cell-folded-summary" },
        });
        /** @type {__VLS_StyleScopedClasses['cell-folded-summary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "folded-source" },
        });
        /** @type {__VLS_StyleScopedClasses['folded-source']} */ ;
        (__VLS_ctx.cell.source.split('\n')[0] || '(empty)');
        if (__VLS_ctx.cell.source.split('\n').length > 1) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "folded-lines" },
            });
            /** @type {__VLS_StyleScopedClasses['folded-lines']} */ ;
            (__VLS_ctx.cell.source.split('\n').length);
        }
    }
    if (!folded.value && __VLS_ctx.cell.language === 'markdown' && isMarkdownPreviewing.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (enterMarkdownEdit) },
            ...{ class: "markdown-preview" },
            ...{ class: ({ empty: !renderedMarkdownSource.value }) },
            title: "Click to edit",
        });
        const __VLS_104 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
        __VLS_104(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (renderedMarkdownSource.value || '<p class=\'placeholder\'>(empty markdown cell)</p>'), }, ...__VLS_directiveHookArgsRest(__VLS_104));
        /** @type {__VLS_StyleScopedClasses['markdown-preview']} */ ;
        /** @type {__VLS_StyleScopedClasses['empty']} */ ;
    }
    if (!folded.value && __VLS_ctx.cell.language === 'widget') {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "widget-source-toggle" },
        });
        /** @type {__VLS_StyleScopedClasses['widget-source-toggle']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(!folded.value && __VLS_ctx.cell.language === 'widget'))
                        throw 0;
                    return (widgetShowSource.value = !widgetShowSource.value);
                    // @ts-ignore
                    [cell, cell, cell, cell, cell, folded, folded, isMarkdownPreviewing, renderedMarkdownSource, renderedMarkdownSource, widgetShowSource, widgetShowSource,];
                } },
            type: "button",
        });
        if (widgetShowSource.value) {
            let __VLS_105;
            /** @ts-ignore @type { | typeof Check} */
            Check;
            // @ts-ignore
            const __VLS_106 = __VLS_asFunctionalComponent1(__VLS_105, new {}({}));
            const __VLS_107 = __VLS_106({}, ...__VLS_functionalComponentArgsRest(__VLS_106));
        }
        else {
            let __VLS_110;
            /** @ts-ignore @type { | typeof Pencil} */
            Pencil;
            // @ts-ignore
            const __VLS_111 = __VLS_asFunctionalComponent1(__VLS_110, new {}({}));
            const __VLS_112 = __VLS_111({}, ...__VLS_functionalComponentArgsRest(__VLS_111));
        }
    }
    if (!folded.value && __VLS_ctx.cell.language === 'widget' && !widgetShowSource.value) {
        const __VLS_115 = WidgetCell;
        // @ts-ignore
        const __VLS_116 = __VLS_asFunctionalComponent1(__VLS_115, new {}({
            // @ts-ignore
            cell: (__VLS_ctx.cell),
        }));
        const __VLS_117 = __VLS_116({
            cell: (__VLS_ctx.cell),
        }, ...__VLS_functionalComponentArgsRest(__VLS_116));
    }
    if (lockedBy.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cell-lock-banner" },
            'data-testid': "cell-lock-banner",
        });
        /** @type {__VLS_StyleScopedClasses['cell-lock-banner']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
        (lockedBy.value);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(lockedBy.value))
                        throw 0;
                    return (__VLS_unwrap(takeOverCell, {})[0](__VLS_ctx.cell.id));
                    // @ts-ignore
                    [cell, cell, cell, folded, widgetShowSource, widgetShowSource, lockedBy, lockedBy, takeOverCell,];
                } },
            type: "button",
        });
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div)({
        ...{ onFocusin: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(focusCellPresence, {})[0](__VLS_ctx.cell.id));
                // @ts-ignore
                [cell, focusCellPresence,];
            } },
        ...{ onFocusout: (...[$event]) => {
                void $event;
                return (__VLS_ctx.cell.language === 'markdown' ? exitMarkdownEditOnBlur() : __VLS_unwrap(flushCellSource, {})[0](__VLS_ctx.cell.id));
                // @ts-ignore
                [cell, cell, flushCellSource,];
            } },
        ref: "editorEl",
        ...{ class: "editor-container" },
    });
    const __VLS_120 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
    __VLS_120(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (!folded.value &&
            (__VLS_ctx.cell.language !== 'widget' || widgetShowSource.value) &&
            !(__VLS_ctx.cell.language === 'markdown' && isMarkdownPreviewing.value)), }, ...__VLS_directiveHookArgsRest(__VLS_120));
    /** @type {__VLS_StyleScopedClasses['editor-container']} */ ;
    if (!folded.value && __VLS_ctx.cell.status === 'running' && __VLS_ctx.cell.streamBuffer) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cell-stream" },
            'data-testid': "cell-stream",
        });
        /** @type {__VLS_StyleScopedClasses['cell-stream']} */ ;
        if ((__VLS_ctx.cell.streamAttempt ?? 1) > 1) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stream-retry-badge" },
            });
            /** @type {__VLS_StyleScopedClasses['stream-retry-badge']} */ ;
            let __VLS_121;
            /** @ts-ignore @type { | typeof RotateCw} */
            RotateCw;
            // @ts-ignore
            const __VLS_122 = __VLS_asFunctionalComponent1(__VLS_121, new {}({}));
            const __VLS_123 = __VLS_122({}, ...__VLS_functionalComponentArgsRest(__VLS_122));
            (__VLS_ctx.cell.streamAttempt);
        }
        if (streamIsStructured.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stream-ticker" },
                'data-testid': "stream-ticker",
            });
            /** @type {__VLS_StyleScopedClasses['stream-ticker']} */ ;
            (__VLS_unwrap(streamCharLabel, {})[0]);
            if (streamPartialPretty.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
                (streamPartialPretty.value);
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                    ...{ class: "stream-tail" },
                });
                /** @type {__VLS_StyleScopedClasses['stream-tail']} */ ;
                (__VLS_unwrap(streamTail, {})[0]);
            }
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
            (__VLS_ctx.cell.streamBuffer);
        }
    }
    if (!folded.value && isStale.value && (__VLS_ctx.cell.output || cellConsoleText(__VLS_ctx.cell))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "previous-run-note" },
        });
        /** @type {__VLS_StyleScopedClasses['previous-run-note']} */ ;
    }
    if (!folded.value && cellConsoleText(__VLS_ctx.cell)) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cell-console" },
            ...{ class: ({ 'previous-run': isStale.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['cell-console']} */ ;
        /** @type {__VLS_StyleScopedClasses['previous-run']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
        (outputExpanded.value || !isLongText(cellConsoleText(__VLS_ctx.cell))
            ? cellConsoleText(__VLS_ctx.cell)
            : compactText(cellConsoleText(__VLS_ctx.cell)));
        if (isLongText(cellConsoleText(__VLS_ctx.cell))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(!folded.value && cellConsoleText(__VLS_ctx.cell)))
                            throw 0;
                        if (!(isLongText(cellConsoleText(__VLS_ctx.cell))))
                            throw 0;
                        return (outputExpanded.value = !outputExpanded.value);
                        // @ts-ignore
                        [cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, folded, folded, folded, folded, isMarkdownPreviewing, widgetShowSource, streamIsStructured, streamCharLabel, streamPartialPretty, streamPartialPretty, streamTail, isStale, isStale, outputExpanded, outputExpanded, outputExpanded,];
                    } },
                ...{ class: "output-toggle" },
            });
            /** @type {__VLS_StyleScopedClasses['output-toggle']} */ ;
            (outputExpanded.value ? 'Show less' : `Show more (${overflowSummary(cellConsoleText(__VLS_ctx.cell))})`);
        }
    }
    if (!folded.value && __VLS_ctx.cell.output) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cell-output" },
            ...{ class: ({ 'previous-run': isStale.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['cell-output']} */ ;
        /** @type {__VLS_StyleScopedClasses['previous-run']} */ ;
        if (__VLS_ctx.cell.output.error) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "output-error" },
            });
            /** @type {__VLS_StyleScopedClasses['output-error']} */ ;
            if (remoteExecutionIssueSummary.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "remote-error-summary" },
                });
                /** @type {__VLS_StyleScopedClasses['remote-error-summary']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "remote-error-label" },
                });
                /** @type {__VLS_StyleScopedClasses['remote-error-label']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (remoteExecutionIssueSummary.value);
                if (lastRemoteWorkerLabel.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (lastRemoteWorkerLabel.value);
                }
                if (lastRemoteTransportLabel.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (lastRemoteTransportLabel.value);
                }
                if (lastRemoteBuildId.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (lastRemoteBuildId.value);
                }
                if (lastRemoteBuildState.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (lastRemoteBuildState.value);
                }
                if (lastRemoteErrorCode.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (lastRemoteErrorCode.value);
                }
                if (effectiveWorkerHealthLabel.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "remote-error-pill" },
                    });
                    /** @type {__VLS_StyleScopedClasses['remote-error-pill']} */ ;
                    (effectiveWorkerHealthLabel.value);
                }
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                ...{ class: "output-error-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['output-error-detail']} */ ;
            (__VLS_ctx.cell.output.traceback || __VLS_ctx.cell.output.error);
            if (__VLS_ctx.cell.output.tracebackFull && __VLS_ctx.cell.output.tracebackFull !== __VLS_ctx.cell.output.traceback) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.details, __VLS_intrinsics.details)({
                    ...{ class: "output-error-full" },
                });
                /** @type {__VLS_StyleScopedClasses['output-error-full']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.summary, __VLS_intrinsics.summary)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                    ...{ class: "output-error-detail" },
                });
                /** @type {__VLS_StyleScopedClasses['output-error-detail']} */ ;
                (__VLS_ctx.cell.output.tracebackFull);
            }
            if (!isInspecting.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(!folded.value && __VLS_ctx.cell.output))
                                throw 0;
                            if (!(__VLS_ctx.cell.output.error))
                                throw 0;
                            if (!(!isInspecting.value))
                                throw 0;
                            return (__VLS_unwrap(openInspect, {})[0](__VLS_ctx.cell.id));
                            // @ts-ignore
                            [cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, effectiveWorkerHealthLabel, effectiveWorkerHealthLabel, folded, lastRemoteWorkerLabel, lastRemoteWorkerLabel, lastRemoteTransportLabel, lastRemoteTransportLabel, lastRemoteBuildId, lastRemoteBuildId, lastRemoteBuildState, lastRemoteBuildState, lastRemoteErrorCode, lastRemoteErrorCode, isStale, outputExpanded, remoteExecutionIssueSummary, remoteExecutionIssueSummary, isInspecting, openInspect,];
                        } },
                    ...{ class: "output-error-inspect" },
                    'data-testid': "error-inspect-inputs",
                    title: "Evaluate expressions against this cell's inputs",
                });
                /** @type {__VLS_StyleScopedClasses['output-error-inspect']} */ ;
            }
            if (__VLS_ctx.cell.suggestInstall && __VLS_ctx.cell.suggestInstallLanguage === 'python') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "suggest-install" },
                });
                /** @type {__VLS_StyleScopedClasses['suggest-install']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (__VLS_ctx.cell.suggestInstall);
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (installSuggestedPackage) },
                    ...{ class: "btn-install" },
                    disabled: (installInProgress.value || __VLS_unwrap(environmentMutationActive, {})[0]),
                });
                /** @type {__VLS_StyleScopedClasses['btn-install']} */ ;
                (installInProgress.value
                    ? `Installing ${__VLS_unwrap(installTargetPackage, {})[0]}`
                    : `Install ${__VLS_ctx.cell.suggestInstall}`);
            }
            else if (__VLS_ctx.cell.suggestInstall &&
                __VLS_ctx.cell.suggestInstallLanguage === 'r' &&
                notebook.value.rEnvironment.hasLockfile) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "suggest-install" },
                });
                /** @type {__VLS_StyleScopedClasses['suggest-install']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (__VLS_ctx.cell.suggestInstall);
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (installSuggestedPackage) },
                    ...{ class: "btn-install" },
                    disabled: (installInProgress.value || __VLS_unwrap(environmentMutationActive, {})[0]),
                });
                /** @type {__VLS_StyleScopedClasses['btn-install']} */ ;
                (installInProgress.value
                    ? `Installing ${__VLS_unwrap(installTargetPackage, {})[0]}`
                    : `Install ${__VLS_ctx.cell.suggestInstall}`);
            }
            else if (__VLS_ctx.cell.suggestInstall && __VLS_ctx.cell.suggestInstallLanguage === 'r') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "suggest-install suggest-install-readonly" },
                });
                /** @type {__VLS_StyleScopedClasses['suggest-install']} */ ;
                /** @type {__VLS_StyleScopedClasses['suggest-install-readonly']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (__VLS_ctx.cell.suggestInstall);
                __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
            }
        }
        else {
            const __VLS_126 = __VLS_tryAsConstant((visibleOutputs.value));
            for (const [output, index] of __VLS_vFor(__VLS_nonNull(__VLS_126))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (outputKey(output, index)),
                    ...{ class: "output-block" },
                });
                /** @type {__VLS_StyleScopedClasses['output-block']} */ ;
                if (output.variant && output.variant !== visibleOutputs.value[index - 1]?.variant) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "output-variant" },
                    });
                    /** @type {__VLS_StyleScopedClasses['output-variant']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    (output.variant);
                }
                if (output.rows?.length && output.columns?.length) {
                    const __VLS_127 = DataTable;
                    // @ts-ignore
                    const __VLS_128 = __VLS_asFunctionalComponent1(__VLS_127, new {}({
                        // @ts-ignore
                        notebookId: (notebookId.value),
                        // @ts-ignore
                        cellId: (__VLS_ctx.cell.id),
                        // @ts-ignore
                        artifactUri: (output.artifactUri || ''),
                        // @ts-ignore
                        columns: (output.columns),
                        // @ts-ignore
                        previewRows: (previewArraysFor(output)),
                        // @ts-ignore
                        total: (output.rowCount ?? output.rows.length),
                    }));
                    const __VLS_129 = __VLS_128({
                        notebookId: (notebookId.value),
                        cellId: (__VLS_ctx.cell.id),
                        artifactUri: (output.artifactUri || ''),
                        columns: (output.columns),
                        previewRows: (previewArraysFor(output)),
                        total: (output.rowCount ?? output.rows.length),
                    }, ...__VLS_functionalComponentArgsRest(__VLS_128));
                }
                else if (output.contentType === 'image/png' && output.inlineDataUrl) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "output-image" },
                    });
                    /** @type {__VLS_StyleScopedClasses['output-image']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.img)({
                        src: (output.inlineDataUrl),
                        alt: "Cell output",
                        width: (output.width || undefined),
                        height: (output.height || undefined),
                    });
                }
                else if (output.contentType === 'text/markdown' && output.markdownText) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "output-markdown" },
                        ...{ class: ({ collapsed: !outputExpanded.value && isLongText(output.markdownText) }) },
                    });
                    const __VLS_132 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
                    __VLS_132(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (renderedMarkdownOutput(output)), }, ...__VLS_directiveHookArgsRest(__VLS_132));
                    /** @type {__VLS_StyleScopedClasses['output-markdown']} */ ;
                    /** @type {__VLS_StyleScopedClasses['collapsed']} */ ;
                }
                if (output.contentType === 'text/markdown' &&
                    output.markdownText &&
                    isLongText(output.markdownText)) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                        ...{ onClick: (...[$event]) => {
                                void $event;
                                if (!(!folded.value && __VLS_ctx.cell.output))
                                    throw 0;
                                if (!!(__VLS_ctx.cell.output.error))
                                    throw 0;
                                if (!(output.contentType === 'text/markdown' &&
                                    output.markdownText &&
                                    isLongText(output.markdownText)))
                                    throw 0;
                                return (outputExpanded.value = !outputExpanded.value);
                                // @ts-ignore
                                [cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, cell, environmentMutationActive, environmentMutationActive, notebook, outputExpanded, outputExpanded, outputExpanded, installInProgress, installInProgress, installInProgress, installInProgress, installTargetPackage, installTargetPackage, visibleOutputs, visibleOutputs, notebookId,];
                            } },
                        ...{ class: "output-toggle" },
                    });
                    /** @type {__VLS_StyleScopedClasses['output-toggle']} */ ;
                    (outputExpanded.value ? 'Show less' : 'Show more');
                }
                else if (output.contentType === 'text/html' && output.artifactUri && notebookId.value) {
                    const __VLS_133 = HtmlOutput;
                    // @ts-ignore
                    const __VLS_134 = __VLS_asFunctionalComponent1(__VLS_133, new {}({
                        // @ts-ignore
                        notebookId: (notebookId.value),
                        // @ts-ignore
                        cellId: (__VLS_ctx.cell.id),
                        // @ts-ignore
                        artifactUri: (output.artifactUri),
                    }));
                    const __VLS_135 = __VLS_134({
                        notebookId: (notebookId.value),
                        cellId: (__VLS_ctx.cell.id),
                        artifactUri: (output.artifactUri),
                    }, ...__VLS_functionalComponentArgsRest(__VLS_134));
                }
                else if (output.scalar !== undefined) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "output-scalar" },
                    });
                    /** @type {__VLS_StyleScopedClasses['output-scalar']} */ ;
                    if (isJsonLike(formatScalar(output.scalar))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
                        const __VLS_138 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
                        __VLS_138(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (highlightJson(outputExpanded.value || !isLongText(formatScalar(output.scalar))
                                ? formatScalar(output.scalar)
                                : compactText(formatScalar(output.scalar)))), }, ...__VLS_directiveHookArgsRest(__VLS_138));
                    }
                    else {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
                        (outputExpanded.value || !isLongText(formatScalar(output.scalar))
                            ? formatScalar(output.scalar)
                            : compactText(formatScalar(output.scalar)));
                    }
                    if (isLongText(formatScalar(output.scalar))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                            ...{ onClick: (...[$event]) => {
                                    void $event;
                                    if (!(!folded.value && __VLS_ctx.cell.output))
                                        throw 0;
                                    if (!!(__VLS_ctx.cell.output.error))
                                        throw 0;
                                    if (!!(output.contentType === 'text/markdown' &&
                                        output.markdownText &&
                                        isLongText(output.markdownText)))
                                        throw 0;
                                    if (!!(output.contentType === 'text/html' && output.artifactUri && notebookId.value))
                                        throw 0;
                                    if (!(output.scalar !== undefined))
                                        throw 0;
                                    if (!(isLongText(formatScalar(output.scalar))))
                                        throw 0;
                                    return (outputExpanded.value = !outputExpanded.value);
                                    // @ts-ignore
                                    [cell, outputExpanded, outputExpanded, outputExpanded, outputExpanded, outputExpanded, notebookId, notebookId,];
                                } },
                            ...{ class: "output-toggle" },
                        });
                        /** @type {__VLS_StyleScopedClasses['output-toggle']} */ ;
                        (outputExpanded.value
                            ? 'Show less'
                            : `Show more (${overflowSummary(formatScalar(output.scalar))})`);
                    }
                }
                // @ts-ignore
                [outputExpanded,];
            }
        }
    }
    const __VLS_139 = CellArtifactStrip;
    // @ts-ignore
    const __VLS_140 = __VLS_asFunctionalComponent1(__VLS_139, new {}({
        // @ts-ignore
        cellId: (__VLS_ctx.cell.id),
    }));
    const __VLS_141 = __VLS_140({
        cellId: (__VLS_ctx.cell.id),
    }, ...__VLS_functionalComponentArgsRest(__VLS_140));
    if (__VLS_ctx.cell.installedPackage) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "install-complete-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['install-complete-hint']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (__VLS_ctx.cell.installedPackage);
    }
    if (isInspecting.value) {
        let __VLS_144;
        /** @ts-ignore @type { | typeof InspectPanel} */
        InspectPanel;
        // @ts-ignore
        const __VLS_145 = __VLS_asFunctionalComponent1(__VLS_144, new {}({
            // @ts-ignore
            cellId: (__VLS_ctx.cell.id),
        }));
        const __VLS_146 = __VLS_145({
            cellId: (__VLS_ctx.cell.id),
        }, ...__VLS_functionalComponentArgsRest(__VLS_145));
    }
    if (isTesting.value) {
        let __VLS_149;
        /** @ts-ignore @type { | typeof TestsPanel} */
        TestsPanel;
        // @ts-ignore
        const __VLS_150 = __VLS_asFunctionalComponent1(__VLS_149, new {}({
            // @ts-ignore
            cellId: (__VLS_ctx.cell.id),
        }));
        const __VLS_151 = __VLS_150({
            cellId: (__VLS_ctx.cell.id),
        }, ...__VLS_functionalComponentArgsRest(__VLS_150));
    }
    if (showCheckpoints.value) {
        let __VLS_154;
        /** @ts-ignore @type { | typeof CheckpointsPanel} */
        CheckpointsPanel;
        // @ts-ignore
        const __VLS_155 = __VLS_asFunctionalComponent1(__VLS_154, new {}({
            // @ts-ignore
            ...{ 'onClose': {} },
            // @ts-ignore
            cellId: (__VLS_ctx.cell.id),
        }));
        const __VLS_156 = __VLS_155({
            ...{ 'onClose': {} },
            cellId: (__VLS_ctx.cell.id),
        }, ...__VLS_functionalComponentArgsRest(__VLS_155));
        let __VLS_159;
        const __VLS_160 = {
            /** @type {typeof __VLS_159.close} */
            onClose: (...[$event]) => {
                void $event;
                if (!(showCheckpoints.value))
                    throw 0;
                return (showCheckpoints.value = false);
                // @ts-ignore
                [cell, cell, cell, cell, cell, cell, isInspecting, isTesting, showCheckpoints, showCheckpoints,];
            },
        };
        void __VLS_160;
        var __VLS_157;
        var __VLS_158;
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
});
export default {};
