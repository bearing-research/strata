/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Diamond, FolderOpen, GraduationCap, Notebook, Plus, RotateCw, X } from '@lucide/vue';
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { useRouter } from 'vue-router';
import { useStrata, } from '../composables/useStrata';
import { preloadNotebookRoute } from '../router';
import { useRecentNotebooks } from '../stores/recentNotebooks';
import { primePrefetchedNotebookSession } from '../utils/notebookSessionPrefetch';
import { clearNotebookPerfMarks, markNotebookPerf, measureNotebookPerf } from '../utils/perf';
import { storedNotInRecents } from '../utils/storedNotebooks';
import ImportReportModal from '../components/ImportReportModal.vue';
import ThemeToggle from '../components/ThemeToggle.vue';
import { useTheme } from '../composables/useTheme';
const router = useRouter();
const strata = useStrata();
const { resolved: theme } = useTheme();
const { entries: recentNotebooks, record, remove, clear } = useRecentNotebooks();
const FALLBACK_NOTEBOOK_PARENT_PATH = '/tmp/strata-notebooks';
const newName = ref('Untitled Notebook');
const newParentPath = ref(FALLBACK_NOTEBOOK_PARENT_PATH);
const availablePythonVersions = ref([]);
const selectedPythonVersion = ref('');
const pythonSelectionFixed = ref(true);
const showNewForm = ref(false);
const showOpenForm = ref(false);
const showSampleForm = ref(false);
const samples = ref([]);
const samplesError = ref(null);
const openingSample = ref(false);
const discoveredNotebooks = ref([]);
const discoveryRoot = ref(null);
const discoveryLoading = ref(false);
const discoveryError = ref(null);
const loading = ref(false);
const error = ref(null);
const failedRecentPath = ref(null);
const failedRecentName = ref(null);
// ---- Jupyter import flow ----
const importInput = ref(null);
const importing = ref(false);
const importError = ref(null);
const importResult = ref(null);
// dragenter / dragleave fire on every child transit, so count the depth and
// clear the hover only at zero.
const dragDepth = ref(0);
const isDragHovering = ref(false);
const otherStoredNotebooks = computed(() => storedNotInRecents(discoveredNotebooks.value, recentNotebooks.value));
async function pruneStaleRecents() {
    // Recents in localStorage outlive deleted notebooks; drop the paths the
    // server no longer resolves so a click doesn't hit "session not found".
    if (recentNotebooks.value.length === 0)
        return;
    try {
        const paths = recentNotebooks.value.map((entry) => entry.path);
        const { valid } = await strata.validateRecentNotebooks(paths);
        const validSet = new Set(valid);
        for (const entry of [...recentNotebooks.value]) {
            if (!validSet.has(entry.path))
                remove(entry.path);
        }
    }
    catch (e) {
        // Best-effort: on failure keep the list; the worst case is a stale entry.
        console.warn('Failed to prune stale recent notebooks', e);
    }
}
async function confirmClearRecents() {
    if (recentNotebooks.value.length === 0)
        return;
    if (!window.confirm('Clear the recent notebooks list? This only removes the local list; the notebook directories on disk are untouched.')) {
        return;
    }
    clear();
}
onMounted(async () => {
    try {
        const data = await strata.getNotebookRuntimeConfig();
        const defaultParentPath = typeof data?.default_parent_path === 'string' && data.default_parent_path.trim()
            ? data.default_parent_path
            : FALLBACK_NOTEBOOK_PARENT_PATH;
        const configuredPythonVersions = Array.isArray(data?.available_python_versions)
            ? data.available_python_versions
                .map((value) => String(value || '').trim())
                .filter((value) => value.length > 0)
            : [];
        availablePythonVersions.value = configuredPythonVersions;
        selectedPythonVersion.value =
            typeof data?.default_python_version === 'string' && data.default_python_version.trim()
                ? data.default_python_version
                : configuredPythonVersions[0] || '';
        pythonSelectionFixed.value =
            data?.python_selection_fixed === true || configuredPythonVersions.length <= 1;
        if (newParentPath.value === FALLBACK_NOTEBOOK_PARENT_PATH) {
            newParentPath.value = defaultParentPath;
        }
    }
    catch (e) {
        console.warn('Failed to load notebook config, using fallback parent path', e);
    }
    void loadDiscoveredNotebooks();
    // Last, so a slow best-effort check doesn't gate the page.
    await pruneStaleRecents();
});
async function createNotebook() {
    if (!newName.value.trim())
        return;
    loading.value = true;
    dismissError();
    void preloadNotebookRoute();
    clearNotebookPerfMarks('create_click', 'create_response', 'create_request_ms', 'create_total_ms');
    markNotebookPerf('create_click');
    try {
        const notebookPath = `${newParentPath.value.replace(/\/+$/, '')}/${newName.value}`;
        const data = await strata.createNotebook(newParentPath.value, newName.value, selectedPythonVersion.value || null);
        markNotebookPerf('create_response');
        measureNotebookPerf('create_request_ms', 'create_click', 'create_response');
        const resolvedPath = data.path || notebookPath;
        primePrefetchedNotebookSession(data);
        record(data.name, resolvedPath, data.session_id);
        markNotebookPerf('create_route_start');
        await router.push({
            name: 'notebook',
            params: { sessionId: data.session_id },
            query: { path: resolvedPath },
        });
    }
    catch (e) {
        error.value = e.message || 'Failed to create notebook';
    }
    finally {
        loading.value = false;
    }
}
function triggerImportPicker() {
    importInput.value?.click();
}
function onImportFileChange(event) {
    const input = event.target;
    const file = input?.files?.[0];
    if (file) {
        void importNotebookFile(file);
    }
    // Reset so picking the same file again re-fires the change event.
    if (input)
        input.value = '';
}
async function importNotebookFile(file) {
    if (!file.name.toLowerCase().endsWith('.ipynb')) {
        importError.value = `Only .ipynb files are supported (got "${file.name}").`;
        return;
    }
    if (importing.value) {
        importError.value = 'An import is already in progress.';
        return;
    }
    importing.value = true;
    importError.value = null;
    dismissError();
    void preloadNotebookRoute();
    try {
        const data = await strata.importNotebook(file);
        importResult.value = data;
    }
    catch (e) {
        importError.value = e?.message || `Failed to import ${file.name}`;
    }
    finally {
        importing.value = false;
    }
}
async function openImportedNotebook() {
    const data = importResult.value;
    if (!data)
        return;
    const resolvedPath = data.path || '';
    primePrefetchedNotebookSession(data);
    if (resolvedPath)
        record(data.name, resolvedPath, data.session_id);
    await router.push({
        name: 'notebook',
        params: { sessionId: data.session_id },
        query: resolvedPath ? { path: resolvedPath } : {},
    });
    importResult.value = null;
}
function dismissImportModal() {
    importResult.value = null;
}
function dismissImportError() {
    importError.value = null;
}
// ---- Page-wide drag-and-drop ----
function isIpynbDrag(event) {
    const items = event.dataTransfer?.items;
    if (!items || items.length === 0)
        return false;
    // During a drag ``DataTransfer.items`` exposes only the kind, not the name;
    // the extension and file count are checked on drop.
    for (let i = 0; i < items.length; i++) {
        if (items[i].kind === 'file')
            return true;
    }
    return false;
}
function onWindowDragEnter(event) {
    if (!isIpynbDrag(event))
        return;
    event.preventDefault();
    dragDepth.value += 1;
    isDragHovering.value = true;
}
function onWindowDragOver(event) {
    if (!isIpynbDrag(event))
        return;
    // Without this the drop event never fires.
    event.preventDefault();
}
function onWindowDragLeave(event) {
    if (!isIpynbDrag(event))
        return;
    dragDepth.value = Math.max(0, dragDepth.value - 1);
    if (dragDepth.value === 0)
        isDragHovering.value = false;
}
function onWindowDrop(event) {
    if (!isIpynbDrag(event))
        return;
    event.preventDefault();
    dragDepth.value = 0;
    isDragHovering.value = false;
    const files = event.dataTransfer?.files;
    if (!files || files.length === 0)
        return;
    if (files.length > 1) {
        importError.value = `Drop one .ipynb at a time (got ${files.length}).`;
        return;
    }
    void importNotebookFile(files[0]);
}
onMounted(() => {
    window.addEventListener('dragenter', onWindowDragEnter);
    window.addEventListener('dragover', onWindowDragOver);
    window.addEventListener('dragleave', onWindowDragLeave);
    window.addEventListener('drop', onWindowDrop);
});
onBeforeUnmount(() => {
    window.removeEventListener('dragenter', onWindowDragEnter);
    window.removeEventListener('dragover', onWindowDragOver);
    window.removeEventListener('dragleave', onWindowDragLeave);
    window.removeEventListener('drop', onWindowDrop);
});
async function loadDiscoveredNotebooks() {
    discoveryLoading.value = true;
    discoveryError.value = null;
    try {
        const data = await strata.discoverNotebooks();
        discoveredNotebooks.value = data.notebooks;
        discoveryRoot.value = data.root;
    }
    catch (e) {
        discoveryError.value = e.message || 'Failed to scan notebook directory';
        discoveredNotebooks.value = [];
    }
    finally {
        discoveryLoading.value = false;
    }
}
// Refresh on open so writes from other notebooks show without a reload.
watch(showOpenForm, (visible) => {
    if (visible)
        void loadDiscoveredNotebooks();
});
async function openNotebook(path) {
    const target = path;
    if (!target)
        return;
    loading.value = true;
    dismissError();
    void preloadNotebookRoute();
    clearNotebookPerfMarks('open_click', 'open_response', 'open_request_ms', 'open_total_ms');
    markNotebookPerf('open_click');
    try {
        const data = await strata.openNotebook(target);
        markNotebookPerf('open_response');
        measureNotebookPerf('open_request_ms', 'open_click', 'open_response');
        const resolvedPath = data.path || target;
        primePrefetchedNotebookSession(data);
        record(data.name, resolvedPath, data.session_id);
        markNotebookPerf('open_route_start');
        await router.push({
            name: 'notebook',
            params: { sessionId: data.session_id },
            query: { path: resolvedPath },
        });
    }
    catch (e) {
        error.value = e.message || 'Failed to open notebook';
        if (path) {
            const failedEntry = recentNotebooks.value.find((entry) => entry.path === path);
            failedRecentPath.value = path;
            failedRecentName.value = failedEntry?.name ?? null;
        }
    }
    finally {
        loading.value = false;
    }
}
// Refresh on open, like the notebook scan above.
watch(showSampleForm, async (visible) => {
    if (!visible)
        return;
    samplesError.value = null;
    try {
        samples.value = await strata.listSamples();
    }
    catch (e) {
        samplesError.value = e.message || 'Failed to list samples';
    }
});
async function openSample(name) {
    loading.value = true;
    openingSample.value = true;
    dismissError();
    void preloadNotebookRoute();
    try {
        const data = await strata.openSample(name);
        primePrefetchedNotebookSession(data);
        record(data.name, data.path || '', data.session_id);
        await router.push({
            name: 'notebook',
            params: { sessionId: data.session_id },
            query: data.path ? { path: data.path } : {},
        });
    }
    catch (e) {
        error.value = e.message || 'Failed to open sample';
    }
    finally {
        loading.value = false;
        openingSample.value = false;
    }
}
function dismissError() {
    error.value = null;
    failedRecentPath.value = null;
    failedRecentName.value = null;
}
function forgetRecent(path) {
    // Local-only: drop from recents list without touching the directory.
    remove(path);
    if (failedRecentPath.value === path) {
        dismissError();
    }
}
async function deleteRecent(path, name) {
    // Destructive: deletes the notebook directory on disk.
    const confirmed = window.confirm(`Delete notebook "${name}"?\n\nThis permanently removes the directory:\n${path}\n\nThis cannot be undone.`);
    if (!confirmed)
        return;
    loading.value = true;
    dismissError();
    try {
        await strata.deleteNotebookByPath(path);
    }
    catch {
        // A 404 means it is already gone; remove from recents anyway.
    }
    remove(path);
    if (failedRecentPath.value === path) {
        dismissError();
    }
    loading.value = false;
}
function formatTime(ts) {
    const d = new Date(ts);
    const now = Date.now();
    const diff = now - ts;
    if (diff < 60_000)
        return 'just now';
    if (diff < 3_600_000)
        return `${Math.floor(diff / 60_000)}m ago`;
    if (diff < 86_400_000)
        return `${Math.floor(diff / 3_600_000)}h ago`;
    return d.toLocaleDateString();
}
const __VLS_ctx = {};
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
const __VLS_dotValueBindings = () => ({
    error: {},
    failedRecentPath: {},
    failedRecentName: {},
    showNewForm: {},
    showOpenForm: {},
    importing: {},
    showSampleForm: {},
    importError: {},
    pythonSelectionFixed: {},
    availablePythonVersions: {},
    discoveryRoot: {},
    discoveryLoading: {},
    discoveryError: {},
    discoveredNotebooks: {},
    loading: {},
    samplesError: {},
    strata: {},
    recentNotebooks: {},
    otherStoredNotebooks: {},
    openingSample: {},
    isDragHovering: {},
    importResult: {},
});
const __VLS_template = () => {
    const { error, failedRecentPath, failedRecentName, showNewForm, showOpenForm, importing, showSampleForm, importError, pythonSelectionFixed, availablePythonVersions, discoveryRoot, discoveryLoading, discoveryError, discoveredNotebooks, loading, samplesError, strata, recentNotebooks, otherStoredNotebooks, openingSample, isDragHovering, importResult } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-inline']} */ ;
    /** @type {__VLS_StyleScopedClasses['action-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['form-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-root']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-error']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['discovery-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['disabled']} */ ;
    /** @type {__VLS_StyleScopedClasses['sample-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['sample-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['sample-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['form-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['recent-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['section-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['recent-clear']} */ ;
    /** @type {__VLS_StyleScopedClasses['recent-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['recent-remove']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "home" },
        'data-testid': "home-page",
    });
    /** @type {__VLS_StyleScopedClasses['home']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "home-theme-slot" },
    });
    /** @type {__VLS_StyleScopedClasses['home-theme-slot']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
    routerLink;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({
        // @ts-ignore
        to: "/artifacts",
        // @ts-ignore
        ...{ class: "nav-link" },
        // @ts-ignore
        dataTestid: "nav-artifacts",
        // @ts-ignore
        title: "What the server has stored. Each notebook keeps its own results.",
    }));
    const __VLS_2 = __VLS_1({
        to: "/artifacts",
        ...{ class: "nav-link" },
        dataTestid: "nav-artifacts",
        title: "What the server has stored. Each notebook keeps its own results.",
    }, ...__VLS_functionalComponentArgsRest(__VLS_1));
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    var __VLS_3;
    const { default: __VLS_5 } = __VLS_nonNull(__VLS_3.slots);
    let __VLS_6;
    /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
    routerLink;
    // @ts-ignore
    const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({
        // @ts-ignore
        to: "/logs",
        // @ts-ignore
        ...{ class: "nav-link" },
        // @ts-ignore
        dataTestid: "nav-logs",
        // @ts-ignore
        title: "Server logs",
    }));
    const __VLS_8 = __VLS_7({
        to: "/logs",
        ...{ class: "nav-link" },
        dataTestid: "nav-logs",
        title: "Server logs",
    }, ...__VLS_functionalComponentArgsRest(__VLS_7));
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    var __VLS_9;
    const { default: __VLS_11 } = __VLS_nonNull(__VLS_9.slots);
    const __VLS_12 = ThemeToggle;
    // @ts-ignore
    const __VLS_13 = __VLS_asFunctionalComponent1(__VLS_12, new {}({}));
    const __VLS_14 = __VLS_13({}, ...__VLS_functionalComponentArgsRest(__VLS_13));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "home-container" },
    });
    /** @type {__VLS_StyleScopedClasses['home-container']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "home-header" },
    });
    /** @type {__VLS_StyleScopedClasses['home-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "logo" },
    });
    /** @type {__VLS_StyleScopedClasses['logo']} */ ;
    let __VLS_17;
    /** @ts-ignore @type { | typeof Diamond} */
    Diamond;
    // @ts-ignore
    const __VLS_18 = __VLS_asFunctionalComponent1(__VLS_17, new {}({
        // @ts-ignore
        fill: "currentColor",
    }));
    const __VLS_19 = __VLS_18({
        fill: "currentColor",
    }, ...__VLS_functionalComponentArgsRest(__VLS_18));
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "subtitle" },
    });
    /** @type {__VLS_StyleScopedClasses['subtitle']} */ ;
    if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "error-banner" },
        });
        /** @type {__VLS_StyleScopedClasses['error-banner']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "error-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['error-copy']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
        (error.value);
        if (failedRecentPath.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(error.value))
                            throw 0;
                        if (!(failedRecentPath.value))
                            throw 0;
                        return (forgetRecent(failedRecentPath.value));
                        // @ts-ignore
                        [error, error, failedRecentPath, failedRecentPath,];
                    } },
                type: "button",
                ...{ class: "btn-inline" },
                'data-testid': "remove-failed-recent",
            });
            /** @type {__VLS_StyleScopedClasses['btn-inline']} */ ;
            (failedRecentName.value ? `"${failedRecentName.value}"` : 'this notebook');
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (dismissError) },
            ...{ class: "btn-dismiss" },
            'aria-label': "Dismiss",
        });
        /** @type {__VLS_StyleScopedClasses['btn-dismiss']} */ ;
        let __VLS_22;
        /** @ts-ignore @type { | typeof X} */
        X;
        // @ts-ignore
        const __VLS_23 = __VLS_asFunctionalComponent1(__VLS_22, new {}({}));
        const __VLS_24 = __VLS_23({}, ...__VLS_functionalComponentArgsRest(__VLS_23));
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "actions" },
    });
    /** @type {__VLS_StyleScopedClasses['actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showNewForm.value = true);
                // @ts-ignore
                [failedRecentName, failedRecentName, showNewForm,];
            } },
        ...{ onMouseenter: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ onFocusin: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ class: "action-card" },
        'data-testid': "action-new-notebook",
    });
    /** @type {__VLS_StyleScopedClasses['action-card']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['action-icon']} */ ;
    let __VLS_27;
    /** @ts-ignore @type { | typeof Plus} */
    Plus;
    // @ts-ignore
    const __VLS_28 = __VLS_asFunctionalComponent1(__VLS_27, new {}({}));
    const __VLS_29 = __VLS_28({}, ...__VLS_functionalComponentArgsRest(__VLS_28));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-label" },
    });
    /** @type {__VLS_StyleScopedClasses['action-label']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showOpenForm.value = true);
                // @ts-ignore
                [showOpenForm,];
            } },
        ...{ onMouseenter: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ onFocusin: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ class: "action-card" },
        'data-testid': "action-open-notebook",
    });
    /** @type {__VLS_StyleScopedClasses['action-card']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['action-icon']} */ ;
    let __VLS_32;
    /** @ts-ignore @type { | typeof FolderOpen} */
    FolderOpen;
    // @ts-ignore
    const __VLS_33 = __VLS_asFunctionalComponent1(__VLS_32, new {}({}));
    const __VLS_34 = __VLS_33({}, ...__VLS_functionalComponentArgsRest(__VLS_33));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-label" },
    });
    /** @type {__VLS_StyleScopedClasses['action-label']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (!importing.value && triggerImportPicker());
                // @ts-ignore
                [importing,];
            } },
        ...{ onMouseenter: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ onFocusin: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ class: "action-card" },
        'data-testid': "action-import-notebook",
        ...{ class: ({ 'action-card-disabled': importing.value }) },
        'aria-disabled': (importing.value || undefined),
    });
    /** @type {__VLS_StyleScopedClasses['action-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['action-card-disabled']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['action-icon']} */ ;
    let __VLS_37;
    /** @ts-ignore @type { | typeof Notebook} */
    Notebook;
    // @ts-ignore
    const __VLS_38 = __VLS_asFunctionalComponent1(__VLS_37, new {}({}));
    const __VLS_39 = __VLS_38({}, ...__VLS_functionalComponentArgsRest(__VLS_38));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-label" },
    });
    /** @type {__VLS_StyleScopedClasses['action-label']} */ ;
    (importing.value ? 'Importing…' : 'Import from Jupyter');
    if (!importing.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "action-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['action-hint']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showSampleForm.value = true);
                // @ts-ignore
                [importing, importing, importing, importing, showSampleForm,];
            } },
        ...{ onMouseenter: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ onFocusin: (...[$event]) => {
                void $event;
                return (void __VLS_unwrap(preloadNotebookRoute, {})[0]());
                // @ts-ignore
                [preloadNotebookRoute,];
            } },
        ...{ class: "action-card" },
        'data-testid': "action-open-sample",
    });
    /** @type {__VLS_StyleScopedClasses['action-card']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['action-icon']} */ ;
    let __VLS_42;
    /** @ts-ignore @type { | typeof GraduationCap} */
    GraduationCap;
    // @ts-ignore
    const __VLS_43 = __VLS_asFunctionalComponent1(__VLS_42, new {}({}));
    const __VLS_44 = __VLS_43({}, ...__VLS_functionalComponentArgsRest(__VLS_43));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "action-label" },
    });
    /** @type {__VLS_StyleScopedClasses['action-label']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        ...{ onChange: (onImportFileChange) },
        ref: "importInput",
        type: "file",
        accept: ".ipynb,application/x-ipynb+json",
        ...{ style: {} },
        'data-testid': "import-file-input",
    });
    if (importError.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "import-error" },
            role: "alert",
            'data-testid': "import-error",
        });
        /** @type {__VLS_StyleScopedClasses['import-error']} */ ;
        (importError.value);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (dismissImportError) },
            ...{ class: "import-error-dismiss" },
            type: "button",
            'aria-label': "Dismiss",
        });
        /** @type {__VLS_StyleScopedClasses['import-error-dismiss']} */ ;
        let __VLS_47;
        /** @ts-ignore @type { | typeof X} */
        X;
        // @ts-ignore
        const __VLS_48 = __VLS_asFunctionalComponent1(__VLS_47, new {}({}));
        const __VLS_49 = __VLS_48({}, ...__VLS_functionalComponentArgsRest(__VLS_48));
    }
    if (showNewForm.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-card" },
            'data-testid': "new-notebook-form",
        });
        /** @type {__VLS_StyleScopedClasses['form-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "form-label" },
        });
        /** @type {__VLS_StyleScopedClasses['form-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            ...{ onKeydown: (createNotebook) },
            value: (__VLS_unwrap(newName, {})[0]),
            type: "text",
            ...{ class: "form-input" },
            'data-testid': "new-notebook-name",
            placeholder: "My Notebook",
        });
        /** @type {__VLS_StyleScopedClasses['form-input']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "form-label" },
        });
        /** @type {__VLS_StyleScopedClasses['form-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            value: (__VLS_unwrap(newParentPath, {})[0]),
            type: "text",
            ...{ class: "form-input" },
            'data-testid': "new-notebook-parent-path",
            placeholder: (__VLS_unwrap(FALLBACK_NOTEBOOK_PARENT_PATH, {})[0]),
        });
        /** @type {__VLS_StyleScopedClasses['form-input']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "form-label" },
        });
        /** @type {__VLS_StyleScopedClasses['form-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (__VLS_unwrap(selectedPythonVersion, {})[0]),
            ...{ class: "form-input" },
            'data-testid': "new-notebook-python-version",
            disabled: (pythonSelectionFixed.value || availablePythonVersions.value.length === 0),
        });
        /** @type {__VLS_StyleScopedClasses['form-input']} */ ;
        const __VLS_52 = __VLS_tryAsConstant((availablePythonVersions.value));
        for (const [version] of __VLS_vFor(__VLS_nonNull(__VLS_52))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (version),
                value: (version),
            });
            (version);
            // @ts-ignore
            [showNewForm, importError, importError, newName, newParentPath, FALLBACK_NOTEBOOK_PARENT_PATH, selectedPythonVersion, pythonSelectionFixed, availablePythonVersions, availablePythonVersions,];
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "form-help" },
        });
        /** @type {__VLS_StyleScopedClasses['form-help']} */ ;
        (pythonSelectionFixed.value
            ? 'This deployment currently provides a fixed notebook Python version.'
            : 'Select the notebook-level Python version before creation.');
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['form-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (createNotebook) },
            ...{ class: "btn" },
            'data-testid': "create-notebook-submit",
            disabled: (loading.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showNewForm.value))
                        throw 0;
                    return (showNewForm.value = false);
                    // @ts-ignore
                    [showNewForm, pythonSelectionFixed, loading,];
                } },
            ...{ class: "btn btn-secondary" },
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    }
    if (showOpenForm.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-card" },
            'data-testid': "open-notebook-form",
        });
        /** @type {__VLS_StyleScopedClasses['form-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "discovery-root" },
        });
        /** @type {__VLS_StyleScopedClasses['discovery-root']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (discoveryRoot.value || '(storage root unknown)');
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (loadDiscoveredNotebooks) },
            ...{ class: "discovery-refresh" },
            'aria-label': "Rescan for notebooks",
            disabled: (discoveryLoading.value),
            title: "Rescan for notebooks",
        });
        /** @type {__VLS_StyleScopedClasses['discovery-refresh']} */ ;
        let __VLS_53;
        /** @ts-ignore @type { | typeof RotateCw} */
        RotateCw;
        // @ts-ignore
        const __VLS_54 = __VLS_asFunctionalComponent1(__VLS_53, new {}({}));
        const __VLS_55 = __VLS_54({}, ...__VLS_functionalComponentArgsRest(__VLS_54));
        if (discoveryLoading.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "discovery-status" },
            });
            /** @type {__VLS_StyleScopedClasses['discovery-status']} */ ;
        }
        else if (discoveryError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "discovery-error" },
            });
            /** @type {__VLS_StyleScopedClasses['discovery-error']} */ ;
            (discoveryError.value);
        }
        else if (!discoveredNotebooks.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "discovery-status" },
            });
            /** @type {__VLS_StyleScopedClasses['discovery-status']} */ ;
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "discovery-list" },
                'data-testid': "open-notebook-list",
            });
            /** @type {__VLS_StyleScopedClasses['discovery-list']} */ ;
            const __VLS_58 = __VLS_tryAsConstant((discoveredNotebooks.value));
            for (const [nb] of __VLS_vFor(__VLS_nonNull(__VLS_58))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(showOpenForm.value))
                                throw 0;
                            if (!!(discoveryLoading.value))
                                throw 0;
                            if (!!(discoveryError.value))
                                throw 0;
                            if (!!(!discoveredNotebooks.value.length))
                                throw 0;
                            return (!loading.value && openNotebook(nb.path));
                            // @ts-ignore
                            [showOpenForm, loading, discoveryRoot, discoveryLoading, discoveryLoading, discoveryError, discoveryError, discoveredNotebooks, discoveredNotebooks,];
                        } },
                    key: (nb.path),
                    ...{ class: "discovery-item" },
                    ...{ class: ({ disabled: loading.value }) },
                    'data-testid': "open-notebook-item",
                    'data-notebook-path': (nb.path),
                });
                /** @type {__VLS_StyleScopedClasses['discovery-item']} */ ;
                /** @type {__VLS_StyleScopedClasses['disabled']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "discovery-name" },
                });
                /** @type {__VLS_StyleScopedClasses['discovery-name']} */ ;
                (nb.name || nb.path.split('/').pop());
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "discovery-path" },
                });
                /** @type {__VLS_StyleScopedClasses['discovery-path']} */ ;
                (nb.path);
                // @ts-ignore
                [loading,];
            }
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['form-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showOpenForm.value))
                        throw 0;
                    return (showOpenForm.value = false);
                    // @ts-ignore
                    [showOpenForm,];
                } },
            ...{ class: "btn btn-secondary" },
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    }
    if (showSampleForm.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-card" },
            'data-testid': "open-sample-form",
        });
        /** @type {__VLS_StyleScopedClasses['form-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "form-help sample-help" },
        });
        /** @type {__VLS_StyleScopedClasses['form-help']} */ ;
        /** @type {__VLS_StyleScopedClasses['sample-help']} */ ;
        if (samplesError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "discovery-error" },
            });
            /** @type {__VLS_StyleScopedClasses['discovery-error']} */ ;
            (samplesError.value);
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "sample-grid" },
                'data-testid': "open-sample-list",
            });
            /** @type {__VLS_StyleScopedClasses['sample-grid']} */ ;
            const __VLS_59 = __VLS_tryAsConstant((__VLS_unwrap(samples, {})[0]));
            for (const [sample] of __VLS_vFor(__VLS_nonNull(__VLS_59))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(showSampleForm.value))
                                throw 0;
                            if (!!(samplesError.value))
                                throw 0;
                            return (openSample(sample.name));
                            // @ts-ignore
                            [showSampleForm, samplesError, samplesError, samples,];
                        } },
                    key: (sample.name),
                    type: "button",
                    ...{ class: "sample-card" },
                    disabled: (loading.value),
                    'data-testid': (`open-sample-${sample.name}`),
                });
                /** @type {__VLS_StyleScopedClasses['sample-card']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.img)({
                    ...{ class: "sample-thumb" },
                    src: (strata.value.sampleThumbnailUrl(sample.name, __VLS_unwrap(theme, {})[0])),
                    alt: "",
                    width: "640",
                    height: "400",
                });
                /** @type {__VLS_StyleScopedClasses['sample-thumb']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "sample-body" },
                });
                /** @type {__VLS_StyleScopedClasses['sample-body']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "sample-title" },
                });
                /** @type {__VLS_StyleScopedClasses['sample-title']} */ ;
                (sample.title);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "sample-description" },
                });
                /** @type {__VLS_StyleScopedClasses['sample-description']} */ ;
                (sample.description);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "sample-run-time" },
                });
                /** @type {__VLS_StyleScopedClasses['sample-run-time']} */ ;
                (sample.first_run_seconds);
                // @ts-ignore
                [loading, strata, theme,];
            }
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "form-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['form-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showSampleForm.value))
                        throw 0;
                    return (showSampleForm.value = false);
                    // @ts-ignore
                    [showSampleForm,];
                } },
            ...{ class: "btn btn-secondary" },
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    }
    if (recentNotebooks.value.length > 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-section" },
        });
        /** @type {__VLS_StyleScopedClasses['recent-section']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-header" },
        });
        /** @type {__VLS_StyleScopedClasses['recent-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({
            ...{ class: "section-title" },
        });
        /** @type {__VLS_StyleScopedClasses['section-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (confirmClearRecents) },
            type: "button",
            ...{ class: "recent-clear" },
            'data-testid': "recent-clear",
            title: "Clear the local recent-notebooks list. Doesn't touch the notebooks on disk.",
        });
        /** @type {__VLS_StyleScopedClasses['recent-clear']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-list" },
        });
        /** @type {__VLS_StyleScopedClasses['recent-list']} */ ;
        const __VLS_60 = __VLS_tryAsConstant((recentNotebooks.value));
        for (const [entry] of __VLS_vFor(__VLS_nonNull(__VLS_60))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(recentNotebooks.value.length > 0))
                            throw 0;
                        return (openNotebook(entry.path));
                        // @ts-ignore
                        [recentNotebooks, recentNotebooks,];
                    } },
                key: (entry.path),
                ...{ class: "recent-item" },
                'data-testid': (`recent-notebook-${entry.name}`),
            });
            /** @type {__VLS_StyleScopedClasses['recent-item']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "recent-info" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-info']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "recent-name" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-name']} */ ;
            (entry.name);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "recent-path" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-path']} */ ;
            (entry.path);
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "recent-meta" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-meta']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "recent-time" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-time']} */ ;
            (formatTime(entry.lastOpened));
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(recentNotebooks.value.length > 0))
                            throw 0;
                        return (deleteRecent(entry.path, entry.name));
                        // @ts-ignore
                        [];
                    } },
                type: "button",
                ...{ class: "recent-remove" },
                'data-testid': (`recent-delete-${entry.name}`),
                'aria-label': (`Delete ${entry.name}`),
                title: "Delete notebook directory from disk",
            });
            /** @type {__VLS_StyleScopedClasses['recent-remove']} */ ;
            // @ts-ignore
            [];
        }
    }
    if (otherStoredNotebooks.value.length > 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-section stored-section" },
        });
        /** @type {__VLS_StyleScopedClasses['recent-section']} */ ;
        /** @type {__VLS_StyleScopedClasses['stored-section']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-header" },
        });
        /** @type {__VLS_StyleScopedClasses['recent-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({
            ...{ class: "section-title" },
        });
        /** @type {__VLS_StyleScopedClasses['section-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "recent-list" },
            'data-testid': "stored-notebook-list",
        });
        /** @type {__VLS_StyleScopedClasses['recent-list']} */ ;
        const __VLS_61 = __VLS_tryAsConstant((otherStoredNotebooks.value));
        for (const [nb] of __VLS_vFor(__VLS_nonNull(__VLS_61))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(otherStoredNotebooks.value.length > 0))
                            throw 0;
                        return (openNotebook(nb.path));
                        // @ts-ignore
                        [otherStoredNotebooks, otherStoredNotebooks,];
                    } },
                key: (nb.path),
                ...{ class: "recent-item" },
                'data-testid': "stored-notebook",
            });
            /** @type {__VLS_StyleScopedClasses['recent-item']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "recent-info" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-info']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "recent-name" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-name']} */ ;
            (nb.name || nb.path.split('/').pop());
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "recent-path" },
            });
            /** @type {__VLS_StyleScopedClasses['recent-path']} */ ;
            (nb.path);
            // @ts-ignore
            [];
        }
    }
    if (loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "loading-overlay" },
            'data-testid': "home-loading",
        });
        /** @type {__VLS_StyleScopedClasses['loading-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "spinner" },
        });
        /** @type {__VLS_StyleScopedClasses['spinner']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
        (openingSample.value
            ? 'Copying the sample and preparing its environment…'
            : 'Loading notebook...');
    }
    if (isDragHovering.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "drag-overlay" },
            'data-testid': "drag-overlay",
            'aria-hidden': "true",
        });
        /** @type {__VLS_StyleScopedClasses['drag-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "drag-overlay-card" },
        });
        /** @type {__VLS_StyleScopedClasses['drag-overlay-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "drag-overlay-icon" },
        });
        /** @type {__VLS_StyleScopedClasses['drag-overlay-icon']} */ ;
        let __VLS_62;
        /** @ts-ignore @type { | typeof Notebook} */
        Notebook;
        // @ts-ignore
        const __VLS_63 = __VLS_asFunctionalComponent1(__VLS_62, new {}({}));
        const __VLS_64 = __VLS_63({}, ...__VLS_functionalComponentArgsRest(__VLS_63));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "drag-overlay-title" },
        });
        /** @type {__VLS_StyleScopedClasses['drag-overlay-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "drag-overlay-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['drag-overlay-hint']} */ ;
    }
    if (importing.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "loading-overlay" },
            'data-testid': "import-loading",
        });
        /** @type {__VLS_StyleScopedClasses['loading-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "spinner" },
        });
        /** @type {__VLS_StyleScopedClasses['spinner']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
    }
    if (importResult.value) {
        const __VLS_67 = ImportReportModal;
        // @ts-ignore
        const __VLS_68 = __VLS_asFunctionalComponent1(__VLS_67, new {}({
            // @ts-ignore
            ...{ 'onOpen': {} },
            // @ts-ignore
            ...{ 'onClose': {} },
            // @ts-ignore
            report: (importResult.value.import_report),
            // @ts-ignore
            notebookName: (importResult.value.name),
        }));
        const __VLS_69 = __VLS_68({
            ...{ 'onOpen': {} },
            ...{ 'onClose': {} },
            report: (importResult.value.import_report),
            notebookName: (importResult.value.name),
        }, ...__VLS_functionalComponentArgsRest(__VLS_68));
        let __VLS_72;
        const __VLS_73 = {
            /** @type {typeof __VLS_72.open} */
            onOpen: (openImportedNotebook),
        };
        void __VLS_73;
        const __VLS_74 = {
            /** @type {typeof __VLS_72.close} */
            onClose: (dismissImportModal),
        };
        void __VLS_74;
        var __VLS_70;
        var __VLS_71;
    }
    // @ts-ignore
    [importing, loading, openingSample, isDragHovering, importResult, importResult, importResult,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
