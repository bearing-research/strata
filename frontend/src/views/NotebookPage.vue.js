/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp, Diamond, Play, RotateCw } from '@lucide/vue';
import { computed, defineAsyncComponent, nextTick, onMounted, onUnmounted, ref, watch } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import { useNotebook } from '../stores/notebook';
import { useRecentNotebooks } from '../stores/recentNotebooks';
import AddCellMenu from '../components/AddCellMenu.vue';
import CellEditor from '../components/CellEditor.vue';
import ExportMenu from '../components/ExportMenu.vue';
import KeyboardShortcutsModal from '../components/KeyboardShortcutsModal.vue';
import OverflowMenu from '../components/OverflowMenu.vue';
import ThemeToggle from '../components/ThemeToggle.vue';
import { useStrata } from '../composables/useStrata';
import { editCell, neighborCell, selectCell } from '../utils/cellFocus';
import { embedSnippet } from '../utils/embedSnippet';
import { editorChrome, editorQuery, isFramed } from '../utils/framed';
import { BASE_PATH } from '../utils/strataBase';
import { clearNotebookPerfMarks, markNotebookPerf, measureNotebookPerf } from '../utils/perf';
import { connectionStatus, dagDrawerStartsCollapsed, NARROW_HEADER_QUERY, overflowActions, settingsAttention, sidebarIsRail, } from '../utils/notebookChrome';
const { defineProps, } = {};
const DagView = defineAsyncComponent(() => import('../components/DagView.vue'));
const NotesPanel = defineAsyncComponent(() => import('../components/NotesPanel.vue'));
const EnvironmentPanel = defineAsyncComponent(() => import('../components/EnvironmentPanel.vue'));
const MountsPanel = defineAsyncComponent(() => import('../components/MountsPanel.vue'));
const ConnectionsPanel = defineAsyncComponent(() => import('../components/ConnectionsPanel.vue'));
const CatalogsPanel = defineAsyncComponent(() => import('../components/CatalogsPanel.vue'));
const SchemaPanel = defineAsyncComponent(() => import('../components/SchemaPanel.vue'));
const RuntimePanel = defineAsyncComponent(() => import('../components/RuntimePanel.vue'));
const AiPanel = defineAsyncComponent(() => import('../components/AiPanel.vue'));
const RegistryPanel = defineAsyncComponent(() => import('../components/RegistryPanel.vue'));
const LineageModal = defineAsyncComponent(() => import('../components/LineageModal.vue'));
const WorkersPanel = defineAsyncComponent(() => import('../components/WorkersPanel.vue'));
const ProfilingPanel = defineAsyncComponent(() => import('../components/ProfilingPanel.vue'));
const ImpactPreview = defineAsyncComponent(() => import('../components/ImpactPreview.vue'));
const InspectSwapConfirm = defineAsyncComponent(() => import('../components/InspectSwapConfirm.vue'));
const ReadConfirm = defineAsyncComponent(() => import('../components/ReadConfirm.vue'));
const props = defineProps();
const route = useRoute();
// Framed by a platform (`?framed=1`): it has the brand, the links and delete.
const chrome = computed(() => editorChrome(route.query));
const router = useRouter();
const { record, remove, findBySessionId } = useRecentNotebooks();
async function copyEmbedSnippet() {
    await navigator.clipboard.writeText(embedSnippet(window.location.origin, BASE_PATH, props.sessionId));
    pushToast('Embed snippet copied to clipboard');
}
const { notebook, orderedCells, variantDisplayCellId, connected, connectError, sessionClosed, sessionGone, notebookPath, hasUnsentEdits, flushDirtyCells, environmentMutationActive, environmentError, workerDefinitionsEditable, workerModeKnown, serviceMode, openBySessionId, openNotebook, updateNotebookNameAction, deleteNotebookAction, addCell, removeCell, moveCell, duplicateCell, executeCellWebSocket, executeNotebookRunAllWebSocket, executeRerunWebSocket, executeNotebookRerunAllWebSocket, cleanupWebSocket, ensureWorkersLoaded, registryEnabled, workersPanelShown, toasts, dismissToast, pushToast, setFramed, } = useNotebook();
// Before the socket opens: it posts each focused cell to the framing page.
setFramed(isFramed(route.query));
// 'execution' is the DAG/Notes/Profiling stack; 'registry' needs registryEnabled.
const bottomTab = ref('execution');
function selectBottomTab(tab) {
    bottomTab.value = tab;
    if (dagDrawerCollapsed.value)
        toggleDagDrawer();
}
const editingName = ref(false);
const nameInput = ref(null);
// One slot per variant group: the active member in switch mode, the
// display-selected member in sweep mode (where every member is active).
const renderedCells = computed(() => {
    const sweepDisplay = new Map();
    for (const g of notebook.variantGroups) {
        if (g.mode === 'sweep')
            sweepDisplay.set(g.group, variantDisplayCellId(g));
    }
    return orderedCells.value.filter((cell) => {
        if (cell.variantActive === false)
            return false;
        if (cell.variantGroup && sweepDisplay.has(cell.variantGroup)) {
            return cell.id === sweepDisplay.get(cell.variantGroup);
        }
        return true;
    });
});
// Deliberately fewer than AddCellMenu offers: get to a first cell, not a choice.
const emptyStateKinds = [
    { language: 'python', label: 'Python', description: 'Code cell (the default)' },
    { language: 'sql', label: 'SQL', description: 'Query a connected database' },
    { language: 'prompt', label: 'Prompt', description: 'LLM-powered template' },
    { language: 'markdown', label: 'Markdown', description: 'Documentation / prose' },
];
// The empty state stays up for the whole `addCell` round-trip, so without a
// latch a double-click creates two cells.
const addingFirstCell = ref(false);
async function addFirstCell(language) {
    if (addingFirstCell.value)
        return;
    addingFirstCell.value = true;
    try {
        await addCell(undefined, language);
    }
    finally {
        addingFirstCell.value = false;
    }
}
const nameDraft = ref('');
const loading = ref(true);
const renamingNotebook = ref(false);
const renameError = ref(null);
const deletingNotebook = ref(false);
const deleteError = ref(null);
const reconnectError = ref(null);
const recoveryPath = ref(null);
const sidebarWidth = ref(340);
const showShortcuts = ref(false);
// --- DAG bottom drawer ---------------------------------------------------
// Large DAGs don't fit a narrow sidebar. Height and collapsed state persist.
const DAG_DRAWER_HEIGHT_KEY = 'strata:dagDrawerHeight';
const DAG_DRAWER_COLLAPSED_KEY = 'strata:dagDrawerCollapsed';
const DAG_DOCKED_KEY = 'strata:dagDocked';
const DAG_DRAWER_DEFAULT_HEIGHT = 320;
const DAG_DRAWER_MIN_HEIGHT = 120;
const DAG_DRAWER_MAX_HEIGHT_FRACTION = 0.8;
function readNumber(key, fallback) {
    try {
        const raw = localStorage.getItem(key);
        const n = raw == null ? NaN : Number(raw);
        return Number.isFinite(n) ? n : fallback;
    }
    catch {
        return fallback;
    }
}
const dagDrawerHeight = ref(readNumber(DAG_DRAWER_HEIGHT_KEY, DAG_DRAWER_DEFAULT_HEIGHT));
const dagDrawerCollapsed = ref((() => {
    try {
        return dagDrawerStartsCollapsed(localStorage.getItem(DAG_DRAWER_COLLAPSED_KEY));
    }
    catch {
        return dagDrawerStartsCollapsed(null);
    }
})());
const dagDocked = ref((() => {
    try {
        return localStorage.getItem(DAG_DOCKED_KEY) === '1';
    }
    catch {
        return false;
    }
})());
const dagSelected = ref(null);
function toggleDagDock() {
    dagDocked.value = !dagDocked.value;
    // Back in the drawer, the graph is only visible with the drawer open on its tab.
    if (!dagDocked.value)
        selectBottomTab('execution');
    try {
        localStorage.setItem(DAG_DOCKED_KEY, dagDocked.value ? '1' : '0');
    }
    catch {
        // Storage blocked: the choice lasts for this page.
    }
}
function clampDagDrawerHeight(h) {
    const maxH = Math.round(window.innerHeight * DAG_DRAWER_MAX_HEIGHT_FRACTION);
    return Math.max(DAG_DRAWER_MIN_HEIGHT, Math.min(maxH, h));
}
let dagResizePointerId = null;
let dagResizeStartY = 0;
let dagResizeStartHeight = 0;
function startDagDrawerResize(event) {
    if (dagDrawerCollapsed.value)
        return;
    dagResizePointerId = event.pointerId;
    dagResizeStartY = event.clientY;
    dagResizeStartHeight = dagDrawerHeight.value;
    document.body.classList.add('resizing-sidebar');
    window.addEventListener('pointermove', handleDagDrawerResize);
    window.addEventListener('pointerup', stopDagDrawerResize);
}
function handleDagDrawerResize(event) {
    if (dagResizePointerId == null)
        return;
    // Dragging up grows the drawer.
    dagDrawerHeight.value = clampDagDrawerHeight(dagResizeStartHeight - (event.clientY - dagResizeStartY));
}
function stopDagDrawerResize() {
    dagResizePointerId = null;
    document.body.classList.remove('resizing-sidebar');
    window.removeEventListener('pointermove', handleDagDrawerResize);
    window.removeEventListener('pointerup', stopDagDrawerResize);
    try {
        localStorage.setItem(DAG_DRAWER_HEIGHT_KEY, String(dagDrawerHeight.value));
    }
    catch {
        /* localStorage unavailable */
    }
}
function toggleDagDrawer() {
    dagDrawerCollapsed.value = !dagDrawerCollapsed.value;
    try {
        localStorage.setItem(DAG_DRAWER_COLLAPSED_KEY, dagDrawerCollapsed.value ? '1' : '0');
    }
    catch {
        /* localStorage unavailable */
    }
}
let skipNextSessionReconnect = null;
function isServiceModeSessionRestriction(message) {
    const normalized = (message || '').toLowerCase();
    return (normalized.includes('service mode') ||
        normalized.includes('session apis are only available in personal mode'));
}
const narrowHeaderMedia = window.matchMedia(NARROW_HEADER_QUERY);
const narrowHeader = ref(narrowHeaderMedia.matches);
function onNarrowHeaderChange(event) {
    narrowHeader.value = event.matches;
}
narrowHeaderMedia.addEventListener('change', onNarrowHeaderChange);
const overflow = computed(() => overflowActions(chrome.value, narrowHeader.value));
const connection = computed(() => connectionStatus(loading.value, connected.value));
const settingsOpen = ref(false);
const attention = computed(() => settingsAttention({
    mounts: notebook.mounts.length,
    worker: notebook.worker,
    environmentBusy: environmentMutationActive.value,
    environmentFailed: Boolean(environmentError.value) ||
        notebook.environment.syncState === 'failed' ||
        notebook.rEnvironment.syncState === 'failed',
}));
const sidebarRail = computed(() => sidebarIsRail(settingsOpen.value, attention.value));
const notebookModeLabel = computed(() => (serviceMode.value ? 'Service mode' : 'Personal mode'));
const notebookModeTitle = computed(() => workerDefinitionsEditable.value
    ? 'Notebook owns its worker catalog and local write flows.'
    : 'Workers and execution policy are controlled by the server.');
const serviceReconnectBlocked = computed(() => isServiceModeSessionRestriction(reconnectError.value));
const reconnectHeading = computed(() => serviceReconnectBlocked.value
    ? 'Service mode does not restore live sessions by URL'
    : sessionClosed.value
        ? 'Notebook closed'
        : 'Reconnect unavailable');
const reconnectSummary = computed(() => serviceReconnectBlocked.value
    ? 'This URL points to a live notebook session. In service mode, browsers reopen notebooks by path and start a fresh session instead of reattaching to an existing one.'
    : reconnectError.value || 'Failed to reconnect to notebook session');
const reconnectActionLabel = computed(() => serviceReconnectBlocked.value ? 'Reopen From Path' : 'Reopen Notebook');
const deleteButtonDisabled = computed(() => deletingNotebook.value || loading.value || environmentMutationActive.value);
const routeNotebookPath = computed(() => {
    const raw = route.query.path;
    return typeof raw === 'string' && raw.trim() ? raw.trim() : null;
});
let resizePointerId = null;
let resizeStartX = 0;
let resizeStartWidth = 340;
function clampSidebarWidth(width) {
    return Math.min(560, Math.max(280, width));
}
function handleGlobalKeydown(e) {
    const tag = e.target?.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || e.target?.closest('.cm-editor'))
        return;
    if (e.key === '?' && !e.ctrlKey && !e.metaKey) {
        e.preventDefault();
        showShortcuts.value = !showShortcuts.value;
    }
    if (e.key === 'Escape') {
        showShortcuts.value = false;
    }
}
// Leaving with typing the server has not taken (the 2 s flush window, or the
// server is down) would lose it, so send what can go and ask about the rest.
function warnUnsentEdits(e) {
    flushDirtyCells();
    if (!hasUnsentEdits())
        return;
    e.preventDefault();
    // Browsers before preventDefault() asked for a prompt wanted returnValue set.
    e.returnValue = true;
}
onMounted(async () => {
    window.addEventListener('keydown', handleGlobalKeydown);
    window.addEventListener('beforeunload', warnUnsentEdits);
    markNotebookPerf('notebook_page_mount');
    measureNotebookPerf('create_route_ms', 'create_route_start', 'notebook_page_mount');
    measureNotebookPerf('open_route_ms', 'open_route_start', 'notebook_page_mount');
    await connectToSession(props.sessionId);
    // Or the header mode badge stays at its fail-closed default until a worker
    // panel opens.
    void ensureWorkersLoaded();
});
watch(() => props.sessionId, async (newId) => {
    if (skipNextSessionReconnect === newId) {
        skipNextSessionReconnect = null;
        return;
    }
    cleanupWebSocket();
    await connectToSession(newId);
});
// The server closed the session: say why and offer the existing reopen-by-path flow.
watch(sessionClosed, (closed) => {
    // Deleting from this page navigates home on its own.
    if (!closed || deletingNotebook.value)
        return;
    reconnectError.value = closed.message;
    recoveryPath.value =
        closed.reason === 'deleted'
            ? null
            : routeNotebookPath.value || findBySessionId(props.sessionId)?.path || null;
});
// The server no longer has this session (it restarted): reopen by path as a new
// session. Typing it never got is carried over and sent once the socket opens.
watch(sessionGone, (gone) => {
    if (!gone || deletingNotebook.value)
        return;
    recoveryPath.value =
        notebookPath.value || routeNotebookPath.value || findBySessionId(props.sessionId)?.path || null;
    if (recoveryPath.value) {
        void reopenNotebookFromRecent();
    }
    else {
        reconnectError.value = 'The server no longer has this notebook session.';
    }
});
async function connectToSession(sessionId) {
    loading.value = true;
    renameError.value = null;
    deleteError.value = null;
    reconnectError.value = null;
    recoveryPath.value = null;
    clearNotebookPerfMarks('session_click', 'connect_start', 'notebook_ready', 'connect_total_ms', 'create_total_ms', 'open_total_ms', 'session_total_ms');
    markNotebookPerf('session_click');
    markNotebookPerf('connect_start');
    try {
        const data = await openBySessionId(sessionId);
        if (data && data.path) {
            record(data.name || notebook.name, data.path, data.session_id || sessionId);
        }
        await nextTick();
        markNotebookPerf('notebook_ready');
        measureNotebookPerf('notebook_mount_to_ready_ms', 'notebook_page_mount', 'notebook_ready');
        measureNotebookPerf('connect_total_ms', 'connect_start', 'notebook_ready');
        measureNotebookPerf('create_total_ms', 'create_click', 'notebook_ready');
        measureNotebookPerf('open_total_ms', 'open_click', 'notebook_ready');
        measureNotebookPerf('session_total_ms', 'session_click', 'notebook_ready');
    }
    catch (e) {
        const message = e?.message || 'Failed to reconnect to notebook session';
        const recoveryCandidate = routeNotebookPath.value || findBySessionId(sessionId)?.path || null;
        if (isServiceModeSessionRestriction(message) && recoveryCandidate) {
            try {
                const data = await openNotebook(recoveryCandidate);
                record(data.name || notebook.name, recoveryCandidate, data.session_id);
                if (typeof data.session_id === 'string' && data.session_id !== props.sessionId) {
                    skipNextSessionReconnect = data.session_id;
                    await router.replace({
                        name: 'notebook',
                        params: { sessionId: data.session_id },
                        query: editorQuery(route.query, recoveryCandidate),
                    });
                }
                return;
            }
            catch (reopenError) {
                reconnectError.value = reopenError?.message || message;
                recoveryPath.value = recoveryCandidate;
                return;
            }
        }
        const recentEntry = findBySessionId(sessionId);
        if (recentEntry) {
            reconnectError.value = message;
            recoveryPath.value = recentEntry.path;
            return;
        }
        console.error('Failed to open session:', e);
        // Framed, home would navigate the parent's frame away from the notebook.
        if (!chrome.value.pageLinks) {
            reconnectError.value = message;
            return;
        }
        router.replace({ name: 'home' });
        return;
    }
    finally {
        loading.value = false;
    }
}
async function reopenNotebookFromRecent() {
    if (!recoveryPath.value)
        return;
    const path = recoveryPath.value;
    loading.value = true;
    reconnectError.value = null;
    try {
        const data = await openNotebook(path);
        record(data.name || notebook.name, path, data.session_id);
        if (typeof data.session_id === 'string' && data.session_id !== props.sessionId) {
            skipNextSessionReconnect = data.session_id;
            await router.replace({
                name: 'notebook',
                params: { sessionId: data.session_id },
                query: editorQuery(route.query, path),
            });
        }
    }
    catch (e) {
        reconnectError.value = e?.message || 'Failed to reopen notebook';
        recoveryPath.value = path;
    }
    finally {
        loading.value = false;
    }
}
async function deleteNotebook() {
    const notebookName = notebook.name || 'Untitled Notebook';
    const confirmed = window.confirm(`Delete notebook "${notebookName}" and all local environment and artifact data? This cannot be undone.`);
    if (!confirmed)
        return;
    deletingNotebook.value = true;
    deleteError.value = null;
    try {
        const data = await deleteNotebookAction();
        const deletedPath = (typeof data?.path === 'string' && data.path) ||
            routeNotebookPath.value ||
            findBySessionId(props.sessionId)?.path ||
            null;
        if (deletedPath) {
            remove(deletedPath);
        }
        await router.replace({ name: 'home' });
    }
    catch (e) {
        deleteError.value = e?.message || 'Failed to delete notebook';
    }
    finally {
        deletingNotebook.value = false;
    }
}
function stopSidebarResize() {
    resizePointerId = null;
    document.body.classList.remove('resizing-sidebar');
    window.removeEventListener('pointermove', handleSidebarResize);
    window.removeEventListener('pointerup', stopSidebarResize);
}
function handleSidebarResize(event) {
    if (resizePointerId == null)
        return;
    sidebarWidth.value = clampSidebarWidth(resizeStartWidth - (event.clientX - resizeStartX));
}
function startSidebarResize(event) {
    if (window.innerWidth <= 980)
        return;
    resizePointerId = event.pointerId;
    resizeStartX = event.clientX;
    resizeStartWidth = sidebarWidth.value;
    document.body.classList.add('resizing-sidebar');
    window.addEventListener('pointermove', handleSidebarResize);
    window.addEventListener('pointerup', stopSidebarResize);
}
onUnmounted(() => {
    narrowHeaderMedia.removeEventListener('change', onNarrowHeaderChange);
    window.removeEventListener('keydown', handleGlobalKeydown);
    window.removeEventListener('beforeunload', warnUnsentEdits);
    stopSidebarResize();
    stopDagDrawerResize();
    cleanupWebSocket();
});
function startEditName() {
    nameDraft.value = notebook.name;
    renameError.value = null;
    editingName.value = true;
    setTimeout(() => nameInput.value?.select(), 0);
}
function cancelEditName() {
    nameDraft.value = notebook.name;
    editingName.value = false;
}
async function commitEditName() {
    if (!editingName.value)
        return;
    const nextName = nameDraft.value.trim();
    if (!nextName) {
        renameError.value = 'Notebook name cannot be empty';
        setTimeout(() => nameInput.value?.select(), 0);
        return;
    }
    if (nextName === notebook.name) {
        editingName.value = false;
        return;
    }
    renamingNotebook.value = true;
    renameError.value = null;
    try {
        const data = await updateNotebookNameAction(nextName);
        const path = routeNotebookPath.value || findBySessionId(props.sessionId)?.path || null;
        if (path) {
            record(data.name || nextName, path, props.sessionId);
        }
        nameDraft.value = data.name || nextName;
        editingName.value = false;
    }
    catch (e) {
        renameError.value = e?.message || 'Failed to rename notebook';
        nameDraft.value = notebook.name;
        setTimeout(() => nameInput.value?.select(), 0);
    }
    finally {
        renamingNotebook.value = false;
    }
}
async function runCell(cellId) {
    if (environmentMutationActive.value)
        return;
    const cell = orderedCells.value.find((c) => c.id === cellId);
    if (!cell || !cell.source.trim())
        return;
    executeCellWebSocket(cellId);
}
async function rerunCell(cellId) {
    if (environmentMutationActive.value)
        return;
    const cell = orderedCells.value.find((c) => c.id === cellId);
    if (!cell || !cell.source.trim())
        return;
    executeRerunWebSocket(cellId);
}
// Keyboard moves between the cells on screen, in their order.
const renderedIds = computed(() => renderedCells.value.map((c) => c.id));
/** Shift+Enter: run, then on to the next cell, adding a Python cell after the last. */
async function runAndAdvance(cellId) {
    // As the Run button: nothing runs while the environment changes, so nothing moves.
    if (environmentMutationActive.value)
        return;
    void runCell(cellId);
    const next = neighborCell(renderedIds.value, cellId, 1);
    if (next) {
        editCell(next);
        return;
    }
    // A second press before the first add returns would add another cell.
    if (appending)
        return;
    appending = true;
    try {
        const added = await addCell();
        if (added)
            editAdded(cellId, added);
    }
    finally {
        appending = false;
    }
}
let appending = false;
/** Into a cell just added, unless the cursor went elsewhere during the round trip. */
function editAdded(from, added) {
    const at = document.activeElement?.closest('[data-cell-id]');
    if (at && at.dataset.cellId !== from)
        return;
    editCell(added);
}
/** Alt+Enter: run, then a new cell below. */
async function runAndInsert(cellId) {
    if (environmentMutationActive.value)
        return;
    void runCell(cellId);
    await insertBelow(cellId);
}
async function insertBelow(cellId) {
    const added = await addCell(cellId);
    if (added)
        editAdded(cellId, added);
}
async function insertAbove(cellId) {
    const added = await addCell(undefined, undefined, cellId);
    if (added)
        editAdded(cellId, added);
}
function goToCell(cellId, step, mode) {
    const next = neighborCell(renderedIds.value, cellId, step);
    if (!next)
        return;
    if (mode === 'edit')
        editCell(next, step < 0 ? 'end' : 'start');
    else
        selectCell(next);
}
async function runAll() {
    await executeNotebookRunAllWebSocket();
}
async function rerunAll() {
    await executeNotebookRerunAllWebSocket();
}
function onExportSelect(option) {
    if (option.embed) {
        void copyEmbedSnippet();
        return;
    }
    if (!option.format)
        return;
    const sid = notebook.sessionId;
    if (!sid)
        return;
    const strata = useStrata();
    strata.downloadExport(sid, option.format, Boolean(option.appView));
}
function goHome() {
    router.push({ name: 'home' });
}
const __VLS_ctx = {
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
const __VLS_dotValueBindings = () => ({
    workerModeKnown: {},
    serviceMode: {},
    chrome: {},
    editingName: {},
    notebook: {},
    overflow: {},
    loading: {},
    workerDefinitionsEditable: {},
    connection: {},
    connected: {},
    showShortcuts: {},
    environmentMutationActive: {},
    deletingNotebook: {},
    connectError: {},
    deleteError: {},
    renameError: {},
    reconnectError: {},
    recoveryPath: {},
    serviceReconnectBlocked: {},
    dagDrawerCollapsed: {},
    renderedCells: {},
    orderedCells: {},
    dagDocked: {},
    sidebarRail: {},
    settingsOpen: {},
    attention: {},
    workersPanelShown: {},
    bottomTab: {},
    registryEnabled: {},
});
const __VLS_template = () => {
    const { workerModeKnown, serviceMode, chrome, editingName, notebook, overflow, loading, workerDefinitionsEditable, connection, connected, showShortcuts, environmentMutationActive, deletingNotebook, connectError, deleteError, renameError, reconnectError, recoveryPath, serviceReconnectBlocked, dagDrawerCollapsed, renderedCells, orderedCells, dagDocked, sidebarRail, settingsOpen, attention, workersPanelShown, bottomTab, registryEnabled } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['add-cell-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['add-prompt-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['header-logs-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['mode-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['mode-badge']} */ ;
    /** @type {__VLS_StyleScopedClasses['settings-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['settings-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header-right']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header-right']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header-right']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header-left']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    /** @type {__VLS_StyleScopedClasses['sidebar-rail']} */ ;
    /** @type {__VLS_StyleScopedClasses['settings-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['sidebar-rail']} */ ;
    /** @type {__VLS_StyleScopedClasses['settings-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['toggle-icon']} */ ;
    /** @type {__VLS_StyleScopedClasses['reconnect-state']} */ ;
    /** @type {__VLS_StyleScopedClasses['reconnect-detail']} */ ;
    /** @type {__VLS_StyleScopedClasses['drawer-tab']} */ ;
    /** @type {__VLS_StyleScopedClasses['drawer-tab']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "app" },
        'data-testid': "notebook-page",
    });
    /** @type {__VLS_StyleScopedClasses['app']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof InspectSwapConfirm} */
    InspectSwapConfirm;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    let __VLS_5;
    /** @ts-ignore @type { | typeof ReadConfirm} */
    ReadConfirm;
    // @ts-ignore
    const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
    const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
    __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
        ...{ class: "header" },
        'data-mode': (workerModeKnown.value ? (serviceMode.value ? 'service' : 'personal') : undefined),
    });
    /** @type {__VLS_StyleScopedClasses['header']} */ ;
    if (chrome.value.brand) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "header-left" },
        });
        /** @type {__VLS_StyleScopedClasses['header-left']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ onClick: (goHome) },
            ...{ class: "logo" },
            role: "button",
            tabindex: "0",
            title: "Home",
        });
        /** @type {__VLS_StyleScopedClasses['logo']} */ ;
        let __VLS_10;
        /** @ts-ignore @type { | typeof Diamond} */
        Diamond;
        // @ts-ignore
        const __VLS_11 = __VLS_asFunctionalComponent1(__VLS_10, new {}({
            // @ts-ignore
            fill: "currentColor",
        }));
        const __VLS_12 = __VLS_11({
            fill: "currentColor",
        }, ...__VLS_functionalComponentArgsRest(__VLS_11));
        if (!editingName.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ onDblclick: (startEditName) },
                ...{ class: "notebook-name" },
                title: (notebook.value.name),
            });
            /** @type {__VLS_StyleScopedClasses['notebook-name']} */ ;
            (notebook.value.name);
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ onBlur: (commitEditName) },
                ...{ onKeydown: (commitEditName) },
                ...{ onKeydown: (cancelEditName) },
                ref: "nameInput",
                ...{ class: "name-input" },
                disabled: (__VLS_unwrap(renamingNotebook, {})[0]),
            });
            (__VLS_unwrap(nameDraft, {})[0]);
            /** @type {__VLS_StyleScopedClasses['name-input']} */ ;
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "header-right" },
    });
    /** @type {__VLS_StyleScopedClasses['header-right']} */ ;
    if (chrome.value.pageLinks && !overflow.value.includes('app')) {
        let __VLS_15;
        /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
        routerLink;
        // @ts-ignore
        const __VLS_16 = __VLS_asFunctionalComponent1(__VLS_15, new {}({
            // @ts-ignore
            to: (`/app/${__VLS_ctx.sessionId}`),
            // @ts-ignore
            ...{ class: "header-logs-link" },
            // @ts-ignore
            dataTestid: "nav-app",
            // @ts-ignore
            title: "Open as read-only app (widgets + outputs)",
        }));
        const __VLS_17 = __VLS_16({
            to: (`/app/${__VLS_ctx.sessionId}`),
            ...{ class: "header-logs-link" },
            dataTestid: "nav-app",
            title: "Open as read-only app (widgets + outputs)",
        }, ...__VLS_functionalComponentArgsRest(__VLS_16));
        /** @type {__VLS_StyleScopedClasses['header-logs-link']} */ ;
        var __VLS_18;
        const { default: __VLS_20 } = __VLS_nonNull(__VLS_18.slots);
        // @ts-ignore
        [workerModeKnown, serviceMode, chrome, chrome, editingName, notebook, notebook, renamingNotebook, nameDraft, overflow, sessionId,];
    }
    const __VLS_21 = ThemeToggle;
    // @ts-ignore
    const __VLS_22 = __VLS_asFunctionalComponent1(__VLS_21, new {}({}));
    const __VLS_23 = __VLS_22({}, ...__VLS_functionalComponentArgsRest(__VLS_22));
    if (chrome.value.modeBadge && !loading.value && notebook.value.id && workerModeKnown.value && serviceMode.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "mode-badge" },
            ...{ class: ({
                    service: !workerDefinitionsEditable.value,
                    personal: workerDefinitionsEditable.value,
                }) },
            title: (__VLS_unwrap(notebookModeTitle, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['mode-badge']} */ ;
        /** @type {__VLS_StyleScopedClasses['service']} */ ;
        /** @type {__VLS_StyleScopedClasses['personal']} */ ;
        (__VLS_unwrap(notebookModeLabel, {})[0]);
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "connection" },
        ...{ class: (connection.value.state) },
        role: "status",
        'data-testid': "notebook-connection",
        'aria-label': (connection.value.label),
        title: (connection.value.label),
    });
    /** @type {__VLS_StyleScopedClasses['connection']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (runAll) },
        ...{ class: "btn" },
        'data-testid': "notebook-run-all",
        disabled: (!connected.value || environmentMutationActive.value),
    });
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    let __VLS_26;
    /** @ts-ignore @type { | typeof Play} */
    Play;
    // @ts-ignore
    const __VLS_27 = __VLS_asFunctionalComponent1(__VLS_26, new {}({
        // @ts-ignore
        fill: "currentColor",
    }));
    const __VLS_28 = __VLS_27({
        fill: "currentColor",
    }, ...__VLS_functionalComponentArgsRest(__VLS_27));
    if (!overflow.value.includes('rerunAll')) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (rerunAll) },
            ...{ class: "btn btn-secondary" },
            'data-testid': "notebook-rerun-all",
            title: "Force re-execute every cell, bypassing cache",
            disabled: (!connected.value || environmentMutationActive.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        let __VLS_31;
        /** @ts-ignore @type { | typeof RotateCw} */
        RotateCw;
        // @ts-ignore
        const __VLS_32 = __VLS_asFunctionalComponent1(__VLS_31, new {}({}));
        const __VLS_33 = __VLS_32({}, ...__VLS_functionalComponentArgsRest(__VLS_32));
    }
    const __VLS_36 = AddCellMenu;
    // @ts-ignore
    const __VLS_37 = __VLS_asFunctionalComponent1(__VLS_36, new {}({
        // @ts-ignore
        ...{ 'onSelect': {} },
        // @ts-ignore
        variant: "header",
        // @ts-ignore
        dataTestid: "notebook-add-cell",
        // @ts-ignore
        disabled: (!connected.value),
    }));
    const __VLS_38 = __VLS_37({
        ...{ 'onSelect': {} },
        variant: "header",
        dataTestid: "notebook-add-cell",
        disabled: (!connected.value),
    }, ...__VLS_functionalComponentArgsRest(__VLS_37));
    let __VLS_41;
    const __VLS_42 = {
        /** @type {typeof __VLS_41.select} */
        onSelect: ((language) => __VLS_unwrap(addCell, {})[0](undefined, language)),
    };
    void __VLS_42;
    var __VLS_39;
    var __VLS_40;
    const __VLS_43 = ExportMenu;
    // @ts-ignore
    const __VLS_44 = __VLS_asFunctionalComponent1(__VLS_43, new {}({
        // @ts-ignore
        ...{ 'onSelect': {} },
        // @ts-ignore
        dataTestid: "notebook-export",
        // @ts-ignore
        disabled: (!notebook.value.id),
    }));
    const __VLS_45 = __VLS_44({
        ...{ 'onSelect': {} },
        dataTestid: "notebook-export",
        disabled: (!notebook.value.id),
    }, ...__VLS_functionalComponentArgsRest(__VLS_44));
    let __VLS_48;
    const __VLS_49 = {
        /** @type {typeof __VLS_48.select} */
        onSelect: (onExportSelect),
    };
    void __VLS_49;
    var __VLS_46;
    var __VLS_47;
    if (!overflow.value.includes('shortcuts')) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(!overflow.value.includes('shortcuts')))
                        throw 0;
                    return (showShortcuts.value = true);
                    // @ts-ignore
                    [workerModeKnown, serviceMode, chrome, notebook, notebook, overflow, overflow, loading, workerDefinitionsEditable, workerDefinitionsEditable, notebookModeTitle, notebookModeLabel, connection, connection, connection, connected, connected, connected, environmentMutationActive, environmentMutationActive, addCell, showShortcuts,];
                } },
            ...{ class: "btn btn-secondary btn-shortcuts" },
            title: "Keyboard shortcuts (?)",
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-shortcuts']} */ ;
    }
    if (overflow.value.length) {
        const __VLS_50 = OverflowMenu || OverflowMenu;
        // @ts-ignore
        const __VLS_51 = __VLS_asFunctionalComponent1(__VLS_50, new {}({}));
        const __VLS_52 = __VLS_51({}, ...__VLS_functionalComponentArgsRest(__VLS_51));
        var __VLS_53;
        const { default: __VLS_55 } = __VLS_nonNull(__VLS_53.slots);
        if (overflow.value.includes('rerunAll')) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (rerunAll) },
                ...{ class: "overflow-item" },
                role: "menuitem",
                'data-testid': "notebook-rerun-all",
                title: "Force re-execute every cell, bypassing cache",
                disabled: (!connected.value || environmentMutationActive.value),
            });
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            let __VLS_56;
            /** @ts-ignore @type { | typeof RotateCw} */
            RotateCw;
            // @ts-ignore
            const __VLS_57 = __VLS_asFunctionalComponent1(__VLS_56, new {}({}));
            const __VLS_58 = __VLS_57({}, ...__VLS_functionalComponentArgsRest(__VLS_57));
        }
        if (overflow.value.includes('app')) {
            let __VLS_61;
            /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
            routerLink;
            // @ts-ignore
            const __VLS_62 = __VLS_asFunctionalComponent1(__VLS_61, new {}({
                // @ts-ignore
                to: (`/app/${__VLS_ctx.sessionId}`),
                // @ts-ignore
                ...{ class: "overflow-item" },
                // @ts-ignore
                role: "menuitem",
                // @ts-ignore
                dataTestid: "nav-app",
                // @ts-ignore
                title: "Open as read-only app (widgets + outputs)",
            }));
            const __VLS_63 = __VLS_62({
                to: (`/app/${__VLS_ctx.sessionId}`),
                ...{ class: "overflow-item" },
                role: "menuitem",
                dataTestid: "nav-app",
                title: "Open as read-only app (widgets + outputs)",
            }, ...__VLS_functionalComponentArgsRest(__VLS_62));
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            var __VLS_64;
            const { default: __VLS_66 } = __VLS_nonNull(__VLS_64.slots);
            // @ts-ignore
            [overflow, overflow, overflow, sessionId, connected, environmentMutationActive,];
        }
        if (overflow.value.includes('shortcuts')) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(overflow.value.length))
                            throw 0;
                        if (!(overflow.value.includes('shortcuts')))
                            throw 0;
                        return (showShortcuts.value = true);
                        // @ts-ignore
                        [overflow, showShortcuts,];
                    } },
                ...{ class: "overflow-item" },
                role: "menuitem",
                title: "Keyboard shortcuts (?)",
            });
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
        }
        if (overflow.value.includes('artifacts')) {
            let __VLS_67;
            /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
            routerLink;
            // @ts-ignore
            const __VLS_68 = __VLS_asFunctionalComponent1(__VLS_67, new {}({
                // @ts-ignore
                to: (`/notebook/${__VLS_ctx.sessionId}/artifacts`),
                // @ts-ignore
                ...{ class: "overflow-item" },
                // @ts-ignore
                role: "menuitem",
                // @ts-ignore
                dataTestid: "nav-artifacts",
                // @ts-ignore
                title: "What this notebook has stored",
            }));
            const __VLS_69 = __VLS_68({
                to: (`/notebook/${__VLS_ctx.sessionId}/artifacts`),
                ...{ class: "overflow-item" },
                role: "menuitem",
                dataTestid: "nav-artifacts",
                title: "What this notebook has stored",
            }, ...__VLS_functionalComponentArgsRest(__VLS_68));
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            var __VLS_70;
            const { default: __VLS_72 } = __VLS_nonNull(__VLS_70.slots);
            // @ts-ignore
            [overflow, sessionId,];
        }
        if (overflow.value.includes('logs')) {
            let __VLS_73;
            /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
            routerLink;
            // @ts-ignore
            const __VLS_74 = __VLS_asFunctionalComponent1(__VLS_73, new {}({
                // @ts-ignore
                to: "/logs",
                // @ts-ignore
                ...{ class: "overflow-item" },
                // @ts-ignore
                role: "menuitem",
                // @ts-ignore
                dataTestid: "nav-logs",
                // @ts-ignore
                title: "Server logs",
            }));
            const __VLS_75 = __VLS_74({
                to: "/logs",
                ...{ class: "overflow-item" },
                role: "menuitem",
                dataTestid: "nav-logs",
                title: "Server logs",
            }, ...__VLS_functionalComponentArgsRest(__VLS_74));
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            var __VLS_76;
            const { default: __VLS_78 } = __VLS_nonNull(__VLS_76.slots);
            // @ts-ignore
            [overflow,];
        }
        if (overflow.value.includes('delete')) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (deleteNotebook) },
                ...{ class: "overflow-item overflow-item-danger" },
                role: "menuitem",
                'data-testid': "notebook-delete",
                disabled: (__VLS_unwrap(deleteButtonDisabled, {})[0]),
                title: (environmentMutationActive.value
                    ? 'Finish the environment update before deleting the notebook.'
                    : ''),
            });
            /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
            /** @type {__VLS_StyleScopedClasses['overflow-item-danger']} */ ;
            (deletingNotebook.value ? 'Deleting…' : 'Delete Notebook');
        }
        // @ts-ignore
        [overflow, environmentMutationActive, deleteButtonDisabled, deletingNotebook,];
    }
    if (connectError.value && !loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "error-banner" },
        });
        /** @type {__VLS_StyleScopedClasses['error-banner']} */ ;
        (connectError.value);
    }
    else if (deleteError.value && !loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "error-banner" },
        });
        /** @type {__VLS_StyleScopedClasses['error-banner']} */ ;
        (deleteError.value);
    }
    else if (renameError.value && !loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "error-banner" },
        });
        /** @type {__VLS_StyleScopedClasses['error-banner']} */ ;
        (renameError.value);
    }
    else if (reconnectError.value && !loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "reconnect-state" },
        });
        /** @type {__VLS_StyleScopedClasses['reconnect-state']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h2, __VLS_intrinsics.h2)({});
        (__VLS_unwrap(reconnectHeading, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "reconnect-message" },
        });
        /** @type {__VLS_StyleScopedClasses['reconnect-message']} */ ;
        (__VLS_unwrap(reconnectSummary, {})[0]);
        if (recoveryPath.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "reconnect-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['reconnect-detail']} */ ;
            (serviceReconnectBlocked.value
                ? 'Reopen the notebook from its last known path to start a fresh session on the shared server:'
                : 'Reopen the notebook from its last known path:');
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (recoveryPath.value);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "reconnect-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['reconnect-actions']} */ ;
        if (recoveryPath.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (reopenNotebookFromRecent) },
                ...{ class: "btn" },
                disabled: (loading.value),
            });
            /** @type {__VLS_StyleScopedClasses['btn']} */ ;
            (__VLS_unwrap(reconnectActionLabel, {})[0]);
        }
        if (chrome.value.pageLinks) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (goHome) },
                ...{ class: "btn btn-secondary" },
                disabled: (loading.value),
            });
            /** @type {__VLS_StyleScopedClasses['btn']} */ ;
            /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        }
    }
    else if (!loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "workspace" },
            ...{ style: ({
                    '--sidebar-width': `${__VLS_unwrap(sidebarWidth, {})[0]}px`,
                    '--dag-drawer-height': dagDrawerCollapsed.value ? '32px' : `${__VLS_unwrap(dagDrawerHeight, {})[0]}px`,
                }) },
        });
        /** @type {__VLS_StyleScopedClasses['workspace']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "main" },
        });
        /** @type {__VLS_StyleScopedClasses['main']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cells-panel" },
            'data-testid': "notebook-cells-panel",
        });
        /** @type {__VLS_StyleScopedClasses['cells-panel']} */ ;
        const __VLS_79 = __VLS_tryAsConstant((renderedCells.value));
        for (const [cell, index] of __VLS_vFor(__VLS_nonNull(__VLS_79))) {
            const __VLS_80 = CellEditor;
            // @ts-ignore
            const __VLS_81 = __VLS_asFunctionalComponent1(__VLS_80, new {}({
                // @ts-ignore
                ...{ 'onRun': {} },
                // @ts-ignore
                ...{ 'onRerun': {} },
                // @ts-ignore
                ...{ 'onRunAdvance': {} },
                // @ts-ignore
                ...{ 'onRunInsert': {} },
                // @ts-ignore
                ...{ 'onGo': {} },
                // @ts-ignore
                ...{ 'onDelete': {} },
                // @ts-ignore
                ...{ 'onAddBelow': {} },
                // @ts-ignore
                ...{ 'onAddAbove': {} },
                // @ts-ignore
                ...{ 'onDuplicate': {} },
                // @ts-ignore
                ...{ 'onMoveUp': {} },
                // @ts-ignore
                ...{ 'onMoveDown': {} },
                // @ts-ignore
                key: (cell.id),
                // @ts-ignore
                cell: (cell),
                // @ts-ignore
                isFirst: (index === 0),
                // @ts-ignore
                isLast: (index === renderedCells.value.length - 1),
            }));
            const __VLS_82 = __VLS_81({
                ...{ 'onRun': {} },
                ...{ 'onRerun': {} },
                ...{ 'onRunAdvance': {} },
                ...{ 'onRunInsert': {} },
                ...{ 'onGo': {} },
                ...{ 'onDelete': {} },
                ...{ 'onAddBelow': {} },
                ...{ 'onAddAbove': {} },
                ...{ 'onDuplicate': {} },
                ...{ 'onMoveUp': {} },
                ...{ 'onMoveDown': {} },
                key: (cell.id),
                cell: (cell),
                isFirst: (index === 0),
                isLast: (index === renderedCells.value.length - 1),
            }, ...__VLS_functionalComponentArgsRest(__VLS_81));
            let __VLS_85;
            const __VLS_86 = {
                /** @type {typeof __VLS_85.run} */
                onRun: (runCell),
            };
            void __VLS_86;
            const __VLS_87 = {
                /** @type {typeof __VLS_85.rerun} */
                onRerun: (rerunCell),
            };
            void __VLS_87;
            const __VLS_88 = {
                /** @type {typeof __VLS_85.runAdvance} */
                onRunAdvance: (runAndAdvance),
            };
            void __VLS_88;
            const __VLS_89 = {
                /** @type {typeof __VLS_85.runInsert} */
                onRunInsert: (runAndInsert),
            };
            void __VLS_89;
            const __VLS_90 = {
                /** @type {typeof __VLS_85.go} */
                onGo: (goToCell),
            };
            void __VLS_90;
            const __VLS_91 = {
                /** @type {typeof __VLS_85.delete} */
                onDelete: (__VLS_unwrap(removeCell, {})[0]),
            };
            void __VLS_91;
            const __VLS_92 = {
                /** @type {typeof __VLS_85.addBelow} */
                onAddBelow: (insertBelow),
            };
            void __VLS_92;
            const __VLS_93 = {
                /** @type {typeof __VLS_85.addAbove} */
                onAddAbove: (insertAbove),
            };
            void __VLS_93;
            const __VLS_94 = {
                /** @type {typeof __VLS_85.duplicate} */
                onDuplicate: (__VLS_unwrap(duplicateCell, {})[0]),
            };
            void __VLS_94;
            const __VLS_95 = {
                /** @type {typeof __VLS_85.moveUp} */
                onMoveUp: ((id) => __VLS_unwrap(moveCell, {})[0](id, 'up')),
            };
            void __VLS_95;
            const __VLS_96 = {
                /** @type {typeof __VLS_85.moveDown} */
                onMoveDown: ((id) => __VLS_unwrap(moveCell, {})[0](id, 'down')),
            };
            void __VLS_96;
            var __VLS_83;
            var __VLS_84;
            // @ts-ignore
            [chrome, loading, loading, loading, loading, loading, loading, loading, connectError, connectError, deleteError, deleteError, renameError, renameError, reconnectError, reconnectHeading, reconnectSummary, recoveryPath, recoveryPath, recoveryPath, serviceReconnectBlocked, reconnectActionLabel, sidebarWidth, dagDrawerCollapsed, dagDrawerHeight, renderedCells, renderedCells, removeCell, duplicateCell, moveCell, moveCell,];
        }
        if (orderedCells.value.length === 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "cells-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['cells-empty']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "cells-empty-title" },
            });
            /** @type {__VLS_StyleScopedClasses['cells-empty-title']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "cells-empty-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['cells-empty-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "cells-empty-kinds" },
            });
            /** @type {__VLS_StyleScopedClasses['cells-empty-kinds']} */ ;
            const __VLS_97 = __VLS_tryAsConstant((__VLS_unwrap(emptyStateKinds, {})[0]));
            for (const [kind] of __VLS_vFor(__VLS_nonNull(__VLS_97))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(connectError.value && !loading.value))
                                throw 0;
                            if (!!(deleteError.value && !loading.value))
                                throw 0;
                            if (!!(renameError.value && !loading.value))
                                throw 0;
                            if (!!(reconnectError.value && !loading.value))
                                throw 0;
                            if (!(!loading.value))
                                throw 0;
                            if (!(orderedCells.value.length === 0))
                                throw 0;
                            return (addFirstCell(kind.language));
                            // @ts-ignore
                            [orderedCells, emptyStateKinds,];
                        } },
                    key: (kind.language),
                    type: "button",
                    ...{ class: "btn btn-secondary" },
                    disabled: (!connected.value || __VLS_unwrap(addingFirstCell, {})[0]),
                    title: (kind.description),
                });
                /** @type {__VLS_StyleScopedClasses['btn']} */ ;
                /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
                (kind.label);
                // @ts-ignore
                [connected, addingFirstCell,];
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "cells-empty-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['cells-empty-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.a, __VLS_intrinsics.a)({
                href: "https://bearingresearch.com/strata/latest/notebook/examples/",
                target: "_blank",
                rel: "noopener",
            });
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "add-cell-row" },
        });
        /** @type {__VLS_StyleScopedClasses['add-cell-row']} */ ;
        const __VLS_98 = AddCellMenu;
        // @ts-ignore
        const __VLS_99 = __VLS_asFunctionalComponent1(__VLS_98, new {}({
            // @ts-ignore
            ...{ 'onSelect': {} },
            // @ts-ignore
            variant: "inline",
            // @ts-ignore
            disabled: (!connected.value),
        }));
        const __VLS_100 = __VLS_99({
            ...{ 'onSelect': {} },
            variant: "inline",
            disabled: (!connected.value),
        }, ...__VLS_functionalComponentArgsRest(__VLS_99));
        let __VLS_103;
        const __VLS_104 = {
            /** @type {typeof __VLS_103.select} */
            onSelect: ((language) => __VLS_unwrap(addCell, {})[0](undefined, language)),
        };
        void __VLS_104;
        var __VLS_101;
        var __VLS_102;
        if (dagDocked.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.aside, __VLS_intrinsics.aside)({
                ...{ class: "dag-dock" },
                'data-testid': "dag-dock",
            });
            /** @type {__VLS_StyleScopedClasses['dag-dock']} */ ;
            let __VLS_105;
            /** @ts-ignore @type { | typeof DagView} */
            DagView;
            // @ts-ignore
            const __VLS_106 = __VLS_asFunctionalComponent1(__VLS_105, new {}({
                // @ts-ignore
                ...{ 'onToggleDock': {} },
                // @ts-ignore
                selected: (__VLS_unwrap(dagSelected, {})[0]),
                // @ts-ignore
                docked: true,
            }));
            const __VLS_107 = __VLS_106({
                ...{ 'onToggleDock': {} },
                selected: (__VLS_unwrap(dagSelected, {})[0]),
                docked: true,
            }, ...__VLS_functionalComponentArgsRest(__VLS_106));
            let __VLS_110;
            const __VLS_111 = {
                /** @type {typeof __VLS_110.toggleDock} */
                onToggleDock: (toggleDagDock),
            };
            void __VLS_111;
            var __VLS_108;
            var __VLS_109;
        }
        if (!sidebarRail.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ onPointerdown: (startSidebarResize) },
                ...{ class: "sidebar-resizer" },
                role: "separator",
                'aria-label': "Resize sidebar",
                'aria-orientation': "vertical",
            });
            /** @type {__VLS_StyleScopedClasses['sidebar-resizer']} */ ;
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.aside, __VLS_intrinsics.aside)({
            ...{ class: "sidebar" },
            ...{ class: ({ 'sidebar-rail': sidebarRail.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['sidebar']} */ ;
        /** @type {__VLS_StyleScopedClasses['sidebar-rail']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!!(connectError.value && !loading.value))
                        throw 0;
                    if (!!(deleteError.value && !loading.value))
                        throw 0;
                    if (!!(renameError.value && !loading.value))
                        throw 0;
                    if (!!(reconnectError.value && !loading.value))
                        throw 0;
                    if (!(!loading.value))
                        throw 0;
                    return (settingsOpen.value = !settingsOpen.value);
                    // @ts-ignore
                    [connected, addCell, dagDocked, dagSelected, sidebarRail, sidebarRail, settingsOpen, settingsOpen,];
                } },
            ...{ class: "settings-toggle" },
            'data-testid': "notebook-settings-toggle",
            'aria-expanded': (settingsOpen.value),
        });
        /** @type {__VLS_StyleScopedClasses['settings-toggle']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "toggle-icon" },
        });
        /** @type {__VLS_StyleScopedClasses['toggle-icon']} */ ;
        if (settingsOpen.value) {
            let __VLS_112;
            /** @ts-ignore @type { | typeof ChevronUp} */
            ChevronUp;
            // @ts-ignore
            const __VLS_113 = __VLS_asFunctionalComponent1(__VLS_112, new {}({}));
            const __VLS_114 = __VLS_113({}, ...__VLS_functionalComponentArgsRest(__VLS_113));
        }
        else {
            let __VLS_117;
            /** @ts-ignore @type { | typeof ChevronDown} */
            ChevronDown;
            // @ts-ignore
            const __VLS_118 = __VLS_asFunctionalComponent1(__VLS_117, new {}({}));
            const __VLS_119 = __VLS_118({}, ...__VLS_functionalComponentArgsRest(__VLS_118));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: (attention.value.mounts ? 'panel-attention' : 'panel-grouped') },
        });
        const __VLS_122 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_122(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value || attention.value.mounts), }, ...__VLS_directiveHookArgsRest(__VLS_122));
        let __VLS_123;
        /** @ts-ignore @type { | typeof MountsPanel} */
        MountsPanel;
        // @ts-ignore
        const __VLS_124 = __VLS_asFunctionalComponent1(__VLS_123, new {}({
            // @ts-ignore
            attention: (attention.value.mounts),
        }));
        const __VLS_125 = __VLS_124({
            attention: (attention.value.mounts),
        }, ...__VLS_functionalComponentArgsRest(__VLS_124));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "panel-grouped" },
        });
        const __VLS_128 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_128(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value), }, ...__VLS_directiveHookArgsRest(__VLS_128));
        /** @type {__VLS_StyleScopedClasses['panel-grouped']} */ ;
        let __VLS_129;
        /** @ts-ignore @type { | typeof ConnectionsPanel} */
        ConnectionsPanel;
        // @ts-ignore
        const __VLS_130 = __VLS_asFunctionalComponent1(__VLS_129, new {}({}));
        const __VLS_131 = __VLS_130({}, ...__VLS_functionalComponentArgsRest(__VLS_130));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "panel-grouped" },
        });
        const __VLS_134 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_134(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value), }, ...__VLS_directiveHookArgsRest(__VLS_134));
        /** @type {__VLS_StyleScopedClasses['panel-grouped']} */ ;
        let __VLS_135;
        /** @ts-ignore @type { | typeof CatalogsPanel} */
        CatalogsPanel;
        // @ts-ignore
        const __VLS_136 = __VLS_asFunctionalComponent1(__VLS_135, new {}({}));
        const __VLS_137 = __VLS_136({}, ...__VLS_functionalComponentArgsRest(__VLS_136));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "panel-grouped" },
        });
        const __VLS_140 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_140(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value), }, ...__VLS_directiveHookArgsRest(__VLS_140));
        /** @type {__VLS_StyleScopedClasses['panel-grouped']} */ ;
        let __VLS_141;
        /** @ts-ignore @type { | typeof SchemaPanel} */
        SchemaPanel;
        // @ts-ignore
        const __VLS_142 = __VLS_asFunctionalComponent1(__VLS_141, new {}({}));
        const __VLS_143 = __VLS_142({}, ...__VLS_functionalComponentArgsRest(__VLS_142));
        if (workersPanelShown.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: (attention.value.worker ? 'panel-attention' : 'panel-grouped') },
            });
            const __VLS_146 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
            __VLS_146(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value || attention.value.worker), }, ...__VLS_directiveHookArgsRest(__VLS_146));
            let __VLS_147;
            /** @ts-ignore @type { | typeof WorkersPanel} */
            WorkersPanel;
            // @ts-ignore
            const __VLS_148 = __VLS_asFunctionalComponent1(__VLS_147, new {}({
                // @ts-ignore
                attention: (attention.value.worker),
            }));
            const __VLS_149 = __VLS_148({
                attention: (attention.value.worker),
            }, ...__VLS_functionalComponentArgsRest(__VLS_148));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "panel-grouped" },
        });
        const __VLS_152 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_152(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value), }, ...__VLS_directiveHookArgsRest(__VLS_152));
        /** @type {__VLS_StyleScopedClasses['panel-grouped']} */ ;
        let __VLS_153;
        /** @ts-ignore @type { | typeof RuntimePanel} */
        RuntimePanel;
        // @ts-ignore
        const __VLS_154 = __VLS_asFunctionalComponent1(__VLS_153, new {}({}));
        const __VLS_155 = __VLS_154({}, ...__VLS_functionalComponentArgsRest(__VLS_154));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "panel-grouped" },
        });
        const __VLS_158 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_158(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value), }, ...__VLS_directiveHookArgsRest(__VLS_158));
        /** @type {__VLS_StyleScopedClasses['panel-grouped']} */ ;
        let __VLS_159;
        /** @ts-ignore @type { | typeof AiPanel} */
        AiPanel;
        // @ts-ignore
        const __VLS_160 = __VLS_asFunctionalComponent1(__VLS_159, new {}({}));
        const __VLS_161 = __VLS_160({}, ...__VLS_functionalComponentArgsRest(__VLS_160));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: (attention.value.environment ? 'panel-attention' : 'panel-grouped') },
        });
        const __VLS_164 = __VLS_asFunctionalDirective(__VLS_directives.vShow, {});
        __VLS_164(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (settingsOpen.value || attention.value.environment), }, ...__VLS_directiveHookArgsRest(__VLS_164));
        let __VLS_165;
        /** @ts-ignore @type { | typeof EnvironmentPanel} */
        EnvironmentPanel;
        // @ts-ignore
        const __VLS_166 = __VLS_asFunctionalComponent1(__VLS_165, new {}({
            // @ts-ignore
            attention: (attention.value.environment),
        }));
        const __VLS_167 = __VLS_166({
            attention: (attention.value.environment),
        }, ...__VLS_functionalComponentArgsRest(__VLS_166));
        if (!dagDrawerCollapsed.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ onPointerdown: (startDagDrawerResize) },
                ...{ class: "dag-drawer-resizer" },
                role: "separator",
                'aria-label': "Resize DAG drawer",
                'aria-orientation': "horizontal",
            });
            /** @type {__VLS_StyleScopedClasses['dag-drawer-resizer']} */ ;
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
            ...{ class: "dag-drawer" },
            ...{ class: ({ collapsed: dagDrawerCollapsed.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['dag-drawer']} */ ;
        /** @type {__VLS_StyleScopedClasses['collapsed']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
            ...{ class: "dag-drawer-header" },
        });
        /** @type {__VLS_StyleScopedClasses['dag-drawer-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "dag-drawer-tabs" },
        });
        /** @type {__VLS_StyleScopedClasses['dag-drawer-tabs']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!!(connectError.value && !loading.value))
                        throw 0;
                    if (!!(deleteError.value && !loading.value))
                        throw 0;
                    if (!!(renameError.value && !loading.value))
                        throw 0;
                    if (!!(reconnectError.value && !loading.value))
                        throw 0;
                    if (!(!loading.value))
                        throw 0;
                    return (selectBottomTab('execution'));
                    // @ts-ignore
                    [dagDrawerCollapsed, dagDrawerCollapsed, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, settingsOpen, attention, attention, attention, attention, attention, attention, attention, attention, attention, workersPanelShown,];
                } },
            ...{ class: "drawer-tab" },
            ...{ class: ({ active: bottomTab.value === 'execution' }) },
        });
        /** @type {__VLS_StyleScopedClasses['drawer-tab']} */ ;
        /** @type {__VLS_StyleScopedClasses['active']} */ ;
        if (registryEnabled.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!!(connectError.value && !loading.value))
                            throw 0;
                        if (!!(deleteError.value && !loading.value))
                            throw 0;
                        if (!!(renameError.value && !loading.value))
                            throw 0;
                        if (!!(reconnectError.value && !loading.value))
                            throw 0;
                        if (!(!loading.value))
                            throw 0;
                        if (!(registryEnabled.value))
                            throw 0;
                        return (selectBottomTab('registry'));
                        // @ts-ignore
                        [bottomTab, registryEnabled,];
                    } },
                ...{ class: "drawer-tab" },
                ...{ class: ({ active: bottomTab.value === 'registry' }) },
            });
            /** @type {__VLS_StyleScopedClasses['drawer-tab']} */ ;
            /** @type {__VLS_StyleScopedClasses['active']} */ ;
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ onClick: (toggleDagDrawer) },
            ...{ class: "dag-drawer-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['dag-drawer-hint']} */ ;
        if (dagDrawerCollapsed.value) {
            let __VLS_170;
            /** @ts-ignore @type { | typeof ChevronUp} */
            ChevronUp;
            // @ts-ignore
            const __VLS_171 = __VLS_asFunctionalComponent1(__VLS_170, new {}({}));
            const __VLS_172 = __VLS_171({}, ...__VLS_functionalComponentArgsRest(__VLS_171));
        }
        else {
            let __VLS_175;
            /** @ts-ignore @type { | typeof ChevronDown} */
            ChevronDown;
            // @ts-ignore
            const __VLS_176 = __VLS_asFunctionalComponent1(__VLS_175, new {}({}));
            const __VLS_177 = __VLS_176({}, ...__VLS_functionalComponentArgsRest(__VLS_176));
        }
        if (!dagDrawerCollapsed.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "dag-drawer-body" },
            });
            /** @type {__VLS_StyleScopedClasses['dag-drawer-body']} */ ;
            if (bottomTab.value === 'execution') {
                if (!dagDocked.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "dag-drawer-graph" },
                    });
                    /** @type {__VLS_StyleScopedClasses['dag-drawer-graph']} */ ;
                    let __VLS_180;
                    /** @ts-ignore @type { | typeof DagView} */
                    DagView;
                    // @ts-ignore
                    const __VLS_181 = __VLS_asFunctionalComponent1(__VLS_180, new {}({
                        // @ts-ignore
                        ...{ 'onToggleDock': {} },
                        // @ts-ignore
                        selected: (__VLS_unwrap(dagSelected, {})[0]),
                    }));
                    const __VLS_182 = __VLS_181({
                        ...{ 'onToggleDock': {} },
                        selected: (__VLS_unwrap(dagSelected, {})[0]),
                    }, ...__VLS_functionalComponentArgsRest(__VLS_181));
                    let __VLS_185;
                    const __VLS_186 = {
                        /** @type {typeof __VLS_185.toggleDock} */
                        onToggleDock: (toggleDagDock),
                    };
                    void __VLS_186;
                    var __VLS_183;
                    var __VLS_184;
                }
                let __VLS_187;
                /** @ts-ignore @type { | typeof NotesPanel} */
                NotesPanel;
                // @ts-ignore
                const __VLS_188 = __VLS_asFunctionalComponent1(__VLS_187, new {}({}));
                const __VLS_189 = __VLS_188({}, ...__VLS_functionalComponentArgsRest(__VLS_188));
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "dag-drawer-profiling" },
                    ...{ class: ({ 'graph-docked': dagDocked.value }) },
                });
                /** @type {__VLS_StyleScopedClasses['dag-drawer-profiling']} */ ;
                /** @type {__VLS_StyleScopedClasses['graph-docked']} */ ;
                let __VLS_192;
                /** @ts-ignore @type { | typeof ProfilingPanel} */
                ProfilingPanel;
                // @ts-ignore
                const __VLS_193 = __VLS_asFunctionalComponent1(__VLS_192, new {}({}));
                const __VLS_194 = __VLS_193({}, ...__VLS_functionalComponentArgsRest(__VLS_193));
            }
            else if (bottomTab.value === 'registry') {
                let __VLS_197;
                /** @ts-ignore @type { | typeof RegistryPanel} */
                RegistryPanel;
                // @ts-ignore
                const __VLS_198 = __VLS_asFunctionalComponent1(__VLS_197, new {}({}));
                const __VLS_199 = __VLS_198({}, ...__VLS_functionalComponentArgsRest(__VLS_198));
            }
        }
    }
    let __VLS_202;
    /** @ts-ignore @type { | typeof ImpactPreview} */
    ImpactPreview;
    // @ts-ignore
    const __VLS_203 = __VLS_asFunctionalComponent1(__VLS_202, new {}({}));
    const __VLS_204 = __VLS_203({}, ...__VLS_functionalComponentArgsRest(__VLS_203));
    const __VLS_207 = KeyboardShortcutsModal;
    // @ts-ignore
    const __VLS_208 = __VLS_asFunctionalComponent1(__VLS_207, new {}({
        // @ts-ignore
        ...{ 'onClose': {} },
        // @ts-ignore
        visible: (showShortcuts.value),
    }));
    const __VLS_209 = __VLS_208({
        ...{ 'onClose': {} },
        visible: (showShortcuts.value),
    }, ...__VLS_functionalComponentArgsRest(__VLS_208));
    let __VLS_212;
    const __VLS_213 = {
        /** @type {typeof __VLS_212.close} */
        onClose: (...[$event]) => {
            void $event;
            return (showShortcuts.value = false);
            // @ts-ignore
            [showShortcuts, showShortcuts, dagDrawerCollapsed, dagDrawerCollapsed, dagDocked, dagDocked, dagSelected, bottomTab, bottomTab, bottomTab,];
        },
    };
    void __VLS_213;
    var __VLS_210;
    var __VLS_211;
    let __VLS_214;
    /** @ts-ignore @type { | typeof LineageModal} */
    LineageModal;
    // @ts-ignore
    const __VLS_215 = __VLS_asFunctionalComponent1(__VLS_214, new {}({}));
    const __VLS_216 = __VLS_215({}, ...__VLS_functionalComponentArgsRest(__VLS_215));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "toast-stack" },
    });
    /** @type {__VLS_StyleScopedClasses['toast-stack']} */ ;
    const __VLS_219 = __VLS_tryAsConstant((__VLS_unwrap(toasts, {})[0]));
    for (const [t] of __VLS_vFor(__VLS_nonNull(__VLS_219))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (__VLS_unwrap(dismissToast, {})[0](t.id));
                    // @ts-ignore
                    [toasts, dismissToast,];
                } },
            key: (t.id),
            ...{ class: "toast" },
            ...{ class: (t.kind) },
        });
        /** @type {__VLS_StyleScopedClasses['toast']} */ ;
        (t.message);
        // @ts-ignore
        [];
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
