/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp, Hourglass } from '@lucide/vue';
import { computed, onMounted, onUnmounted, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { useStrata } from '../composables/useStrata';
import PythonVersionModal from './PythonVersionModal.vue';
const { defineProps, } = {};
const { notebook, dependencies, resolvedDependencies, dependencyLoading, dependencyError, environmentLoading, environmentError, environmentWarnings, environmentLastAction, environmentOperation, environmentJobHistory, environmentMutationActive, environmentImportPreview, addDependencyAction, removeDependencyAction, syncEnvironmentAction, exportRequirementsAction, previewRequirementsImportAction, importRequirementsAction, previewEnvironmentYamlImportAction, importEnvironmentYamlAction, clearEnvironmentImportPreview, fetchDependencies, fetchEnvironment, fetchRPackagesAction, initRenvAction, addRPackageAction, connected, updatePythonVersionAction, } = useNotebook();
// R packages are fetched separately so open doesn't block on Rscript;
// refetch when the sync state changes (a restore can change the list).
onMounted(() => {
    if (notebook.rEnvironment.hasLockfile) {
        fetchRPackagesAction();
    }
});
watch(() => [notebook.rEnvironment.hasLockfile, notebook.rEnvironment.syncState], ([hasLockfile, syncState], [, prevSync]) => {
    if (hasLockfile && syncState !== prevSync) {
        fetchRPackagesAction();
    }
});
const strata = useStrata();
// Versions are fetched when the modal opens; the picker is rarely used.
const pythonModalOpen = ref(false);
const pythonModalBusy = ref(false);
const pythonModalError = ref(null);
const pythonAvailable = ref([]);
async function openPythonModal() {
    pythonModalError.value = null;
    if (pythonAvailable.value.length === 0) {
        try {
            const data = await strata.getNotebookRuntimeConfig();
            const raw = data;
            pythonAvailable.value = Array.isArray(raw.available_python_versions)
                ? raw.available_python_versions
                    .map((v) => String(v || '').trim())
                    .filter((v) => v.length > 0)
                : [];
        }
        catch (err) {
            pythonModalError.value = err.message || 'Failed to load available Python versions';
        }
    }
    pythonModalOpen.value = true;
}
function closePythonModal() {
    if (pythonModalBusy.value)
        return;
    pythonModalOpen.value = false;
}
async function confirmPythonChange(version) {
    pythonModalBusy.value = true;
    pythonModalError.value = null;
    try {
        // Returns server errors as ``error`` rather than throwing.
        const result = await updatePythonVersionAction(version);
        if (result.error) {
            pythonModalError.value = result.error;
            return;
        }
        // Progress arrives over environment_job_progress frames.
        pythonModalOpen.value = false;
    }
    finally {
        pythonModalBusy.value = false;
    }
}
const newPackage = ref('');
const props = defineProps();
const showPanel = ref(false);
const packageView = ref('declared');
const packageFilter = ref('');
const requirementsMode = ref(null);
const requirementsText = ref('');
const importFileName = ref('');
const lastPreviewSignature = ref(null);
const syncStateLabel = computed(() => {
    switch (notebook.environment.syncState) {
        case 'pending':
            return 'Initializing';
        case 'ready':
            return 'Ready';
        case 'fallback':
            return 'PATH Fallback';
        case 'failed':
            return 'Failed';
        default:
            return 'Unknown';
    }
});
const syncStateClass = computed(() => `state-${notebook.environment.syncState}`);
const syncButtonLabel = computed(() => environmentMutationActive.value && environmentOperation.value?.action === 'sync'
    ? 'Rebuilding…'
    : 'Rebuild .venv');
const shortLockfileHash = computed(() => notebook.environment.lockfileHash ? notebook.environment.lockfileHash.slice(0, 12) : 'none');
// The on-disk hash, not the last good sync's; ``syncState`` says if they match.
const shortRLockHash = computed(() => notebook.rEnvironment.currentLockHash
    ? notebook.rEnvironment.currentLockHash.slice(0, 12)
    : 'none');
const rLastSyncedLabel = computed(() => {
    if (!notebook.rEnvironment.lastSyncedAt)
        return 'Not synced yet';
    return new Date(notebook.rEnvironment.lastSyncedAt).toLocaleString();
});
// An R env job is in flight: the R card shows it live, not only the footer.
const rOperationRunning = computed(() => environmentMutationActive.value &&
    (environmentOperation.value?.action === 'r_init' ||
        environmentOperation.value?.action === 'r_add'));
const rOperationIsInit = computed(() => environmentMutationActive.value && environmentOperation.value?.action === 'r_init');
// Without renv the label is "System R", not "Not set up": R cells still work
// against the system library, and "Not set up" read as an error.
const rSyncStateLabel = computed(() => {
    if (rOperationRunning.value) {
        return rOperationIsInit.value ? 'Bootstrapping…' : 'Installing…';
    }
    if (!notebook.rEnvironment.hasLockfile)
        return 'System R';
    switch (notebook.rEnvironment.syncState) {
        case 'ok':
            return 'In sync';
        case 'never':
            return 'Not synced yet';
        case 'outdated':
            return 'Lockfile edited';
        case 'failed':
            return 'Last sync failed';
        default:
            return 'Unknown';
    }
});
// Shares the Python card's ``.state-*`` palette.
const rStateDotClass = computed(() => {
    if (rOperationRunning.value)
        return 'state-pending';
    if (!notebook.rEnvironment.hasLockfile)
        return 'state-unknown';
    switch (notebook.rEnvironment.syncState) {
        case 'ok':
            return 'state-ready';
        case 'never':
            return 'state-pending';
        case 'outdated':
            return 'state-fallback';
        case 'failed':
            return 'state-failed';
        default:
            return 'state-unknown';
    }
});
// Short tail of the running job's output: long compile logs would dominate.
const rOperationTail = computed(() => {
    if (!rOperationRunning.value)
        return '';
    const op = environmentOperation.value;
    if (!op)
        return '';
    const text = (op.stderr || '') + (op.stderr && op.stdout ? '\n' : '') + (op.stdout || '');
    if (!text)
        return '';
    const lines = text
        .split('\n')
        .map((line) => line.trimEnd())
        .filter((line) => line.length > 0);
    return lines.slice(-6).join('\n');
});
// ``Date.now()`` isn't reactive, so tick for the duration counter, only while
// an R job is live.
const nowMs = ref(Date.now());
let nowTickHandle = null;
watch(rOperationRunning, (running) => {
    if (running) {
        nowMs.value = Date.now();
        if (nowTickHandle === null) {
            nowTickHandle = window.setInterval(() => {
                nowMs.value = Date.now();
            }, 1000);
        }
    }
    else if (nowTickHandle !== null) {
        window.clearInterval(nowTickHandle);
        nowTickHandle = null;
    }
}, { immediate: true });
onUnmounted(() => {
    if (nowTickHandle !== null) {
        window.clearInterval(nowTickHandle);
        nowTickHandle = null;
    }
});
const rOperationDurationLabel = computed(() => {
    if (!rOperationRunning.value)
        return '';
    const op = environmentOperation.value;
    if (!op)
        return '';
    const elapsedSec = Math.floor((nowMs.value - op.startedAt) / 1000);
    if (elapsedSec < 60)
        return `${elapsedSec}s`;
    const m = Math.floor(elapsedSec / 60);
    const s = elapsedSec - m * 60;
    return `${m}m ${s}s`;
});
// R cells without a lockfile still need the section, for "Initialize renv".
const hasAnyRCell = computed(() => notebook.cells.some((c) => c.language === 'r'));
const showRSection = computed(() => notebook.rEnvironment.hasLockfile || hasAnyRCell.value);
// The backend validator enforces ``[A-Za-z][A-Za-z0-9.]*``.
const newRPackage = ref('');
const newRPackageValid = computed(() => /^[A-Za-z][A-Za-z0-9.]*$/.test(newRPackage.value.trim()));
async function submitInitRenv() {
    await initRenvAction();
}
async function submitAddRPackage() {
    const pkg = newRPackage.value.trim();
    if (!pkg)
        return;
    await addRPackageAction(pkg);
    newRPackage.value = '';
}
// Tells an empty library from a probe that couldn't run. ``failed`` has its
// own error block below the list.
const rPackagesEmptyMessage = computed(() => {
    if (notebook.rEnvironment.packages.length > 0)
        return '';
    switch (notebook.rEnvironment.packagesStatus) {
        case 'ok':
            return 'No R packages installed in the project library.';
        case 'rscript_missing':
            return 'Rscript not available. Install R to list packages.';
        case 'renv_not_active':
            return 'renv has not been initialised in this notebook yet.';
        case 'unknown':
            return 'Loading packages…';
        case 'absent':
        case 'failed':
        default:
            return '';
    }
});
const lastSyncedLabel = computed(() => {
    if (!notebook.environment.lastSyncedAt)
        return 'Not synced yet';
    return new Date(notebook.environment.lastSyncedAt).toLocaleString();
});
const lastSyncDurationLabel = computed(() => {
    if (notebook.environment.lastSyncDurationMs == null)
        return 'Unknown';
    return `${notebook.environment.lastSyncDurationMs} ms`;
});
const interpreterSourceLabel = computed(() => {
    switch (notebook.environment.interpreterSource) {
        case 'venv':
            return 'Notebook venv';
        case 'path':
            return 'PATH fallback';
        default:
            return 'Unknown';
    }
});
const filteredDeclaredDependencies = computed(() => {
    const query = packageFilter.value.trim().toLowerCase();
    if (!query)
        return dependencies.value;
    return dependencies.value.filter((dep) => `${dep.name} ${dep.specifier} ${dep.version}`.toLowerCase().includes(query));
});
const filteredResolvedDependencies = computed(() => {
    const query = packageFilter.value.trim().toLowerCase();
    if (!query)
        return resolvedDependencies.value;
    return resolvedDependencies.value.filter((dep) => `${dep.name} ${dep.version}`.toLowerCase().includes(query));
});
const currentPackageList = computed(() => packageView.value === 'declared'
    ? filteredDeclaredDependencies.value
    : filteredResolvedDependencies.value);
const currentImportSignature = computed(() => {
    if (!requirementsMode.value || requirementsMode.value === 'requirements-export')
        return null;
    return `${requirementsMode.value}:${requirementsText.value}`;
});
const hasFreshImportPreview = computed(() => {
    if (!environmentImportPreview.value)
        return false;
    if (lastPreviewSignature.value !== currentImportSignature.value)
        return false;
    return ((requirementsMode.value === 'requirements-import' &&
        environmentImportPreview.value.kind === 'requirements') ||
        (requirementsMode.value === 'yaml-import' &&
            environmentImportPreview.value.kind === 'environment_yaml'));
});
const lastActionLabel = computed(() => {
    const action = environmentLastAction.value;
    if (!action)
        return '';
    const verb = action.action === 'add'
        ? `Added ${action.packageName}`
        : action.action === 'remove'
            ? `Removed ${action.packageName}`
            : action.action === 'import'
                ? 'Imported environment file'
                : 'Rebuilt environment';
    const stale = action.staleCellCount > 0
        ? ` · ${action.staleCellCount} cell${action.staleCellCount === 1 ? '' : 's'} affected`
        : '';
    const lockfile = action.lockfileChanged ? ' · lockfile changed' : ' · lockfile unchanged';
    return `${verb}${lockfile}${stale}`;
});
const operationTitle = computed(() => {
    if (!environmentOperation.value)
        return '';
    switch (environmentOperation.value.action) {
        case 'add':
            return 'Package install';
        case 'remove':
            return 'Package removal';
        case 'import':
            return 'Environment import';
        case 'sync':
            return 'Environment rebuild';
        default:
            return 'Environment operation';
    }
});
const operationStatusLabel = computed(() => {
    if (!environmentOperation.value)
        return '';
    switch (environmentOperation.value.status) {
        case 'running':
            return 'Running';
        case 'failed':
            return 'Failed';
        default:
            return 'Completed';
    }
});
const operationStatusClass = computed(() => environmentOperation.value ? `operation-${environmentOperation.value.status}` : '');
const operationPhaseLabel = computed(() => {
    const phase = environmentOperation.value?.phase;
    if (!phase)
        return '';
    return phase
        .split('_')
        .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
        .join(' ');
});
const operationDurationLabel = computed(() => {
    if (!environmentOperation.value || environmentOperation.value.durationMs == null)
        return 'Timing…';
    return `${environmentOperation.value.durationMs} ms`;
});
const recentEnvironmentOperations = computed(() => environmentJobHistory.value
    .filter((operation) => operation.id !== environmentOperation.value?.id)
    .slice(0, 5));
function operationTimestampLabel(timestamp) {
    if (timestamp == null)
        return 'Unknown time';
    return new Date(timestamp).toLocaleString();
}
watch(showPanel, (open) => {
    if (open) {
        void fetchDependencies();
        void fetchEnvironment();
    }
}, { flush: 'post' });
watch(() => props.attention, (needed) => {
    if (needed)
        showPanel.value = true;
}, { immediate: true });
async function addPackage() {
    const pkg = newPackage.value.trim();
    if (!pkg)
        return;
    await addDependencyAction(pkg);
    newPackage.value = '';
}
async function removePackage(name) {
    await removeDependencyAction(name);
}
async function openRequirementsExport() {
    requirementsText.value = await exportRequirementsAction();
    importFileName.value = '';
    lastPreviewSignature.value = null;
    clearEnvironmentImportPreview();
    requirementsMode.value = 'requirements-export';
}
function openRequirementsImport() {
    requirementsText.value = '';
    importFileName.value = '';
    lastPreviewSignature.value = null;
    clearEnvironmentImportPreview();
    requirementsMode.value = 'requirements-import';
}
function openEnvironmentYamlImport() {
    requirementsText.value = '';
    importFileName.value = '';
    lastPreviewSignature.value = null;
    clearEnvironmentImportPreview();
    requirementsMode.value = 'yaml-import';
}
function closeRequirementsEditor() {
    requirementsMode.value = null;
    importFileName.value = '';
    lastPreviewSignature.value = null;
    clearEnvironmentImportPreview();
}
async function previewImport() {
    if (requirementsMode.value === 'requirements-export')
        return;
    if (requirementsMode.value === 'yaml-import') {
        await previewEnvironmentYamlImportAction(requirementsText.value);
    }
    else {
        await previewRequirementsImportAction(requirementsText.value);
    }
    if (!environmentError.value) {
        lastPreviewSignature.value = currentImportSignature.value;
    }
}
async function applyRequirementsImport() {
    if (!hasFreshImportPreview.value)
        return;
    if (requirementsMode.value === 'yaml-import') {
        await importEnvironmentYamlAction(requirementsText.value);
    }
    else {
        await importRequirementsAction(requirementsText.value);
    }
    if (!environmentError.value) {
        lastPreviewSignature.value = null;
        requirementsMode.value = null;
    }
}
async function handleImportFile(event) {
    const input = event.target;
    const file = input.files?.[0];
    if (!file)
        return;
    requirementsText.value = await file.text();
    importFileName.value = file.name;
    lastPreviewSignature.value = null;
    clearEnvironmentImportPreview();
    input.value = '';
}
function downloadRequirements() {
    const blob = new Blob([requirementsText.value], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'requirements.txt';
    link.click();
    URL.revokeObjectURL(url);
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
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
void {};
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
    showPanel: {},
    notebook: {},
    connected: {},
    environmentMutationActive: {},
    dependencyLoading: {},
    requirementsMode: {},
    importFileName: {},
    environmentImportPreview: {},
    hasFreshImportPreview: {},
    requirementsText: {},
    environmentLoading: {},
    packageView: {},
    newPackage: {},
    dependencyError: {},
    currentPackageList: {},
    showRSection: {},
    rOperationRunning: {},
    rOperationIsInit: {},
    environmentOperation: {},
    rOperationTail: {},
    newRPackageValid: {},
    rPackagesEmptyMessage: {},
    lastActionLabel: {},
    operationPhaseLabel: {},
    recentEnvironmentOperations: {},
    environmentError: {},
    environmentWarnings: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, connected, environmentMutationActive, dependencyLoading, requirementsMode, importFileName, environmentImportPreview, hasFreshImportPreview, requirementsText, environmentLoading, packageView, newPackage, dependencyError, currentPackageList, showRSection, rOperationRunning, rOperationIsInit, environmentOperation, rOperationTail, newRPackageValid, rPackagesEmptyMessage, lastActionLabel, operationPhaseLabel, recentEnvironmentOperations, environmentError, environmentWarnings } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['env-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-sync']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-sync']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-stat-button']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-stat-button']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-package']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-bootstrap-explainer']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-live-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-add-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-button']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-r-button']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-operation-command']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-operation-log']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-operation-stream']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-operation-stream']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-history-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-history-topline']} */ ;
    /** @type {__VLS_StyleScopedClasses['file-picker']} */ ;
    /** @type {__VLS_StyleScopedClasses['requirements-textarea']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['package-view-tab']} */ ;
    /** @type {__VLS_StyleScopedClasses['dep-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-add']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-remove']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "env-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['env-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "env-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['env-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "dep-count" },
    });
    /** @type {__VLS_StyleScopedClasses['dep-count']} */ ;
    (notebook.value.environment.declaredPackageCount);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "toggle-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['toggle-icon']} */ ;
    if (showPanel.value) {
        let __VLS_0;
        /** @ts-ignore @type { | typeof ChevronUp} */
        ChevronUp;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    }
    else {
        let __VLS_5;
        /** @ts-ignore @type { | typeof ChevronDown} */
        ChevronDown;
        // @ts-ignore
        const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
        const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
    }
    if (showPanel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-content" },
        });
        /** @type {__VLS_StyleScopedClasses['env-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
            ...{ class: "env-section env-section--python" },
        });
        /** @type {__VLS_StyleScopedClasses['env-section']} */ ;
        /** @type {__VLS_StyleScopedClasses['env-section--python']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
            ...{ class: "env-section-header" },
        });
        /** @type {__VLS_StyleScopedClasses['env-section-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-section-title" },
        });
        /** @type {__VLS_StyleScopedClasses['env-section-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-section-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-section-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-section-state" },
        });
        /** @type {__VLS_StyleScopedClasses['env-section-state']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "status-dot" },
            ...{ class: (__VLS_unwrap(syncStateClass, {})[0]) },
        });
        /** @type {__VLS_StyleScopedClasses['status-dot']} */ ;
        (__VLS_unwrap(syncStateLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['env-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(syncEnvironmentAction, {})[0]) },
            ...{ class: "btn-sync" },
            disabled: (!connected.value || environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn-sync']} */ ;
        (__VLS_unwrap(syncButtonLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (openRequirementsExport) },
            ...{ class: "btn-secondary" },
            disabled: (!connected.value || environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (openRequirementsImport) },
            ...{ class: "btn-secondary" },
            disabled: (!connected.value || environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (openEnvironmentYamlImport) },
            ...{ class: "btn-secondary" },
            disabled: (!connected.value || environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stats" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stats']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (openPythonModal) },
            type: "button",
            ...{ class: "env-stat-value env-stat-button" },
            disabled: (environmentMutationActive.value),
            title: (environmentMutationActive.value
                ? 'Cannot change Python while another environment update is running'
                : 'Click to change the notebook\'s Python version'),
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
        /** @type {__VLS_StyleScopedClasses['env-stat-button']} */ ;
        (notebook.value.environment.requestedPythonVersion || 'Unknown');
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
        (notebook.value.environment.runtimePythonVersion ||
            notebook.value.environment.pythonVersion ||
            'Unknown');
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
        (notebook.value.environment.declaredPackageCount);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
        (notebook.value.environment.resolvedPackageCount);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "env-stat-value" },
            title: (notebook.value.environment.lockfileHash),
        });
        /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
        (__VLS_unwrap(shortLockfileHash, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-meta" },
        });
        /** @type {__VLS_StyleScopedClasses['env-meta']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({});
        (__VLS_unwrap(lastSyncedLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({});
        (__VLS_unwrap(lastSyncDurationLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({});
        (__VLS_unwrap(interpreterSourceLabel, {})[0]);
        if (notebook.value.environment.venvPython) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (notebook.value.environment.venvPython);
        }
        else if (!notebook.value.environment.hasLockfile) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({});
        }
        if (requirementsMode.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "requirements-editor" },
            });
            /** @type {__VLS_StyleScopedClasses['requirements-editor']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "requirements-header" },
            });
            /** @type {__VLS_StyleScopedClasses['requirements-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
            (requirementsMode.value === 'requirements-export'
                ? 'requirements.txt Export'
                : requirementsMode.value === 'yaml-import'
                    ? 'environment.yaml Import'
                    : 'requirements.txt Import');
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (closeRequirementsEditor) },
                ...{ class: "btn-link" },
            });
            /** @type {__VLS_StyleScopedClasses['btn-link']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "requirements-help" },
            });
            /** @type {__VLS_StyleScopedClasses['requirements-help']} */ ;
            (requirementsMode.value === 'requirements-export'
                ? 'These are the direct notebook dependencies managed by pyproject.toml and uv.lock.'
                : requirementsMode.value === 'yaml-import'
                    ? 'Paste or upload a Conda-style environment.yaml. Preview first; apply will replace the notebook’s direct dependencies. Channels and python pins are imported best-effort and may be ignored with warnings.'
                    : 'Paste or upload plain package specifiers, one per line. Preview first; apply will replace the notebook’s direct dependencies. Comments are allowed; pip flags and nested includes are not.');
            if (requirementsMode.value !== 'requirements-export') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "requirements-file-row" },
                });
                /** @type {__VLS_StyleScopedClasses['requirements-file-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                    ...{ class: "file-picker" },
                });
                /** @type {__VLS_StyleScopedClasses['file-picker']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    ...{ onChange: (handleImportFile) },
                    type: "file",
                    accept: (requirementsMode.value === 'yaml-import'
                        ? '.yaml,.yml,text/yaml,text/x-yaml'
                        : '.txt,text/plain'),
                });
                if (importFileName.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "file-name" },
                    });
                    /** @type {__VLS_StyleScopedClasses['file-name']} */ ;
                    (importFileName.value);
                }
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.textarea)({
                value: (requirementsText.value),
                ...{ class: "requirements-textarea" },
                readonly: (requirementsMode.value === 'requirements-export'),
                placeholder: (requirementsMode.value === 'yaml-import'
                    ? 'name: demo\ndependencies:\n  - python=3.13\n  - pyarrow=18.0.0\n  - pip:\n      - requests==2.32.3'
                    : 'pandas==2.2.3\nnumpy>=2.0'),
            });
            /** @type {__VLS_StyleScopedClasses['requirements-textarea']} */ ;
            if (environmentImportPreview.value && hasFreshImportPreview.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "import-preview" },
                });
                /** @type {__VLS_StyleScopedClasses['import-preview']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "import-preview-summary" },
                });
                /** @type {__VLS_StyleScopedClasses['import-preview-summary']} */ ;
                (environmentImportPreview.value.importedCount);
                (environmentImportPreview.value.importedCount === 1 ? '' : 's');
                (environmentImportPreview.value.additions.length);
                (environmentImportPreview.value.removals.length);
                (environmentImportPreview.value.unchanged.length);
                if (environmentImportPreview.value.additions.length > 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "import-preview-block" },
                    });
                    /** @type {__VLS_StyleScopedClasses['import-preview-block']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                        ...{ class: "import-preview-list" },
                    });
                    /** @type {__VLS_StyleScopedClasses['import-preview-list']} */ ;
                    const __VLS_10 = __VLS_tryAsConstant((environmentImportPreview.value.additions));
                    for (const [dep] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                            key: (`add-${dep.name}-${dep.specifier}`),
                        });
                        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                        (dep.name);
                        (dep.specifier || '');
                        // @ts-ignore
                        [showPanel, showPanel, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, syncStateClass, syncStateLabel, syncEnvironmentAction, connected, connected, connected, connected, environmentMutationActive, environmentMutationActive, environmentMutationActive, environmentMutationActive, environmentMutationActive, environmentMutationActive, dependencyLoading, dependencyLoading, dependencyLoading, dependencyLoading, environmentLoading, environmentLoading, environmentLoading, environmentLoading, syncButtonLabel, shortLockfileHash, lastSyncedLabel, lastSyncDurationLabel, interpreterSourceLabel, requirementsMode, requirementsMode, requirementsMode, requirementsMode, requirementsMode, requirementsMode, requirementsMode, requirementsMode, requirementsMode, importFileName, importFileName, requirementsText, environmentImportPreview, environmentImportPreview, environmentImportPreview, environmentImportPreview, environmentImportPreview, environmentImportPreview, environmentImportPreview, environmentImportPreview, hasFreshImportPreview,];
                    }
                }
                if (environmentImportPreview.value.removals.length > 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "import-preview-block" },
                    });
                    /** @type {__VLS_StyleScopedClasses['import-preview-block']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                        ...{ class: "import-preview-list" },
                    });
                    /** @type {__VLS_StyleScopedClasses['import-preview-list']} */ ;
                    const __VLS_11 = __VLS_tryAsConstant((environmentImportPreview.value.removals));
                    for (const [dep] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                            key: (`remove-${dep.name}-${dep.specifier}`),
                        });
                        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                        (dep.name);
                        (dep.specifier || '');
                        // @ts-ignore
                        [environmentImportPreview, environmentImportPreview,];
                    }
                }
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "requirements-actions" },
            });
            /** @type {__VLS_StyleScopedClasses['requirements-actions']} */ ;
            if (requirementsMode.value === 'requirements-export') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (downloadRequirements) },
                    ...{ class: "btn-secondary" },
                    disabled: (!requirementsText.value),
                });
                /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
            }
            if (requirementsMode.value !== 'requirements-export') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (previewImport) },
                    ...{ class: "btn-secondary" },
                    disabled: (!connected.value ||
                        environmentMutationActive.value ||
                        dependencyLoading.value ||
                        environmentLoading.value ||
                        !requirementsText.value.trim()),
                });
                /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
                (environmentLoading.value ? 'Previewing…' : 'Preview Import');
            }
            if (requirementsMode.value !== 'requirements-export') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (applyRequirementsImport) },
                    ...{ class: "btn-sync" },
                    disabled: (!connected.value ||
                        environmentMutationActive.value ||
                        dependencyLoading.value ||
                        environmentLoading.value ||
                        !requirementsText.value.trim() ||
                        !hasFreshImportPreview.value),
                });
                /** @type {__VLS_StyleScopedClasses['btn-sync']} */ ;
                (environmentLoading.value ? 'Importing…' : 'Apply Import');
            }
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "package-view-bar" },
        });
        /** @type {__VLS_StyleScopedClasses['package-view-bar']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "package-view-tabs" },
        });
        /** @type {__VLS_StyleScopedClasses['package-view-tabs']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showPanel.value))
                        throw 0;
                    return (packageView.value = 'declared');
                    // @ts-ignore
                    [connected, connected, environmentMutationActive, environmentMutationActive, dependencyLoading, dependencyLoading, environmentLoading, environmentLoading, environmentLoading, environmentLoading, requirementsMode, requirementsMode, requirementsMode, requirementsText, requirementsText, requirementsText, hasFreshImportPreview, packageView,];
                } },
            ...{ class: "package-view-tab" },
            ...{ class: ({ active: packageView.value === 'declared' }) },
        });
        /** @type {__VLS_StyleScopedClasses['package-view-tab']} */ ;
        /** @type {__VLS_StyleScopedClasses['active']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showPanel.value))
                        throw 0;
                    return (packageView.value = 'resolved');
                    // @ts-ignore
                    [packageView, packageView,];
                } },
            ...{ class: "package-view-tab" },
            ...{ class: ({ active: packageView.value === 'resolved' }) },
        });
        /** @type {__VLS_StyleScopedClasses['package-view-tab']} */ ;
        /** @type {__VLS_StyleScopedClasses['active']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            value: (__VLS_unwrap(packageFilter, {})[0]),
            type: "text",
            ...{ class: "package-filter" },
            placeholder: "Filter packages",
        });
        /** @type {__VLS_StyleScopedClasses['package-filter']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "add-dep" },
        });
        /** @type {__VLS_StyleScopedClasses['add-dep']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            ...{ onKeydown: (addPackage) },
            value: (newPackage.value),
            type: "text",
            placeholder: "Add package (e.g. pandas)",
            ...{ class: "dep-input" },
            disabled: (!connected.value || environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['dep-input']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addPackage) },
            ...{ class: "btn-add" },
            disabled: (!connected.value ||
                environmentMutationActive.value ||
                dependencyLoading.value ||
                environmentLoading.value ||
                !newPackage.value.trim()),
        });
        /** @type {__VLS_StyleScopedClasses['btn-add']} */ ;
        (environmentMutationActive.value ? '…' : dependencyLoading.value ? '…' : '+');
        if (dependencyError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "dep-error" },
            });
            /** @type {__VLS_StyleScopedClasses['dep-error']} */ ;
            (dependencyError.value);
        }
        if (currentPackageList.value.length === 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "dep-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['dep-empty']} */ ;
            (packageView.value === 'declared' ? 'No declared packages' : 'No resolved packages');
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "dep-list" },
            });
            /** @type {__VLS_StyleScopedClasses['dep-list']} */ ;
            const __VLS_12 = __VLS_tryAsConstant((currentPackageList.value));
            for (const [dep] of __VLS_vFor(__VLS_nonNull(__VLS_12))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    key: (`${packageView.value}-${dep.name}-${dep.specifier}-${dep.version}`),
                    ...{ class: "dep-item" },
                });
                /** @type {__VLS_StyleScopedClasses['dep-item']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "dep-details" },
                });
                /** @type {__VLS_StyleScopedClasses['dep-details']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "dep-name" },
                });
                /** @type {__VLS_StyleScopedClasses['dep-name']} */ ;
                (dep.name);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "dep-version" },
                });
                /** @type {__VLS_StyleScopedClasses['dep-version']} */ ;
                (packageView.value === 'resolved'
                    ? dep.version || 'unknown'
                    : dep.version || dep.specifier || 'unpinned');
                if (packageView.value === 'declared') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                        ...{ onClick: (...[$event]) => {
                                void $event;
                                if (!(showPanel.value))
                                    throw 0;
                                if (!!(currentPackageList.value.length === 0))
                                    throw 0;
                                if (!(packageView.value === 'declared'))
                                    throw 0;
                                return (removePackage(dep.name));
                                // @ts-ignore
                                [connected, connected, environmentMutationActive, environmentMutationActive, environmentMutationActive, dependencyLoading, dependencyLoading, dependencyLoading, environmentLoading, environmentLoading, packageView, packageView, packageView, packageView, packageView, packageFilter, newPackage, newPackage, dependencyError, dependencyError, currentPackageList, currentPackageList,];
                            } },
                        ...{ class: "btn-remove" },
                        title: "Remove",
                        disabled: (environmentMutationActive.value || dependencyLoading.value || environmentLoading.value),
                    });
                    /** @type {__VLS_StyleScopedClasses['btn-remove']} */ ;
                }
                // @ts-ignore
                [environmentMutationActive, dependencyLoading, environmentLoading,];
            }
        }
        if (showRSection.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
                ...{ class: "env-section env-section--r" },
            });
            /** @type {__VLS_StyleScopedClasses['env-section']} */ ;
            /** @type {__VLS_StyleScopedClasses['env-section--r']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
                ...{ class: "env-section-header" },
            });
            /** @type {__VLS_StyleScopedClasses['env-section-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-section-title" },
            });
            /** @type {__VLS_StyleScopedClasses['env-section-title']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "env-section-label" },
            });
            /** @type {__VLS_StyleScopedClasses['env-section-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "env-section-state" },
            });
            /** @type {__VLS_StyleScopedClasses['env-section-state']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "status-dot" },
                ...{ class: (__VLS_unwrap(rStateDotClass, {})[0]) },
            });
            /** @type {__VLS_StyleScopedClasses['status-dot']} */ ;
            (__VLS_unwrap(rSyncStateLabel, {})[0]);
            if (rOperationRunning.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-section-state-duration" },
                });
                /** @type {__VLS_StyleScopedClasses['env-section-state-duration']} */ ;
                (__VLS_unwrap(rOperationDurationLabel, {})[0]);
            }
            if (rOperationRunning.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-r-live" },
                });
                /** @type {__VLS_StyleScopedClasses['env-r-live']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-r-live-headline" },
                });
                /** @type {__VLS_StyleScopedClasses['env-r-live-headline']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-r-live-spinner" },
                    'aria-hidden': "true",
                });
                /** @type {__VLS_StyleScopedClasses['env-r-live-spinner']} */ ;
                let __VLS_13;
                /** @ts-ignore @type { | typeof Hourglass} */
                Hourglass;
                // @ts-ignore
                const __VLS_14 = __VLS_asFunctionalComponent1(__VLS_13, new {}({}));
                const __VLS_15 = __VLS_14({}, ...__VLS_functionalComponentArgsRest(__VLS_14));
                (rOperationIsInit.value ? 'Setting up renv…' : 'Installing R package…');
                if (environmentOperation.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-r-live-command" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-live-command']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    (environmentOperation.value.command);
                }
                if (rOperationIsInit.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                        ...{ class: "env-r-live-hint" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-live-hint']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                }
                if (rOperationTail.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                        ...{ class: "env-r-live-tail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-live-tail']} */ ;
                    (rOperationTail.value);
                }
            }
            else if (!notebook.value.rEnvironment.hasLockfile) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-r-bootstrap" },
                });
                /** @type {__VLS_StyleScopedClasses['env-r-bootstrap']} */ ;
                if (notebook.value.rEnvironment.systemRVersion) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-r-bootstrap-meta" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-bootstrap-meta']} */ ;
                    (notebook.value.rEnvironment.systemRVersion);
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                    ...{ class: "env-r-bootstrap-explainer" },
                });
                /** @type {__VLS_StyleScopedClasses['env-r-bootstrap-explainer']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (submitInitRenv) },
                    type: "button",
                    ...{ class: "env-r-button" },
                    disabled: (environmentMutationActive.value),
                });
                /** @type {__VLS_StyleScopedClasses['env-r-button']} */ ;
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-stats" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stats']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-stat" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-label" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-value" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
                (notebook.value.rEnvironment.rVersion || 'Unknown');
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-stat" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-label" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-value" },
                    title: (notebook.value.rEnvironment.currentLockHash),
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
                (__VLS_unwrap(shortRLockHash, {})[0]);
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-stat" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-label" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-label']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-stat-value" },
                });
                /** @type {__VLS_StyleScopedClasses['env-stat-value']} */ ;
                (__VLS_unwrap(rLastSyncedLabel, {})[0]);
                if (notebook.value.rEnvironment.syncError) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-r-error" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-error']} */ ;
                    (notebook.value.rEnvironment.syncError);
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.form, __VLS_intrinsics.form)({
                    ...{ onSubmit: (submitAddRPackage) },
                    ...{ class: "env-r-add-form" },
                });
                /** @type {__VLS_StyleScopedClasses['env-r-add-form']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    value: (__VLS_unwrap(newRPackage, {})[0]),
                    type: "text",
                    ...{ class: "env-r-add-input" },
                    placeholder: "R package (e.g. ggplot2)",
                    disabled: (environmentMutationActive.value),
                    spellcheck: "false",
                    autocomplete: "off",
                });
                /** @type {__VLS_StyleScopedClasses['env-r-add-input']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    type: "submit",
                    ...{ class: "env-r-button" },
                    disabled: (!newRPackageValid.value || environmentMutationActive.value || !notebook.value.rEnvironment.hasLockfile),
                });
                /** @type {__VLS_StyleScopedClasses['env-r-button']} */ ;
                if (notebook.value.rEnvironment.packages.length > 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.details, __VLS_intrinsics.details)({
                        ...{ class: "env-r-packages" },
                        open: true,
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-packages']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.summary, __VLS_intrinsics.summary)({
                        ...{ class: "env-r-packages-summary" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-packages-summary']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "env-r-count" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-count']} */ ;
                    (notebook.value.rEnvironment.packages.length);
                    __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                        ...{ class: "env-r-package-list" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-package-list']} */ ;
                    const __VLS_18 = __VLS_tryAsConstant((notebook.value.rEnvironment.packages));
                    for (const [pkg] of __VLS_vFor(__VLS_nonNull(__VLS_18))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                            key: (pkg.name),
                            ...{ class: "env-r-package" },
                        });
                        /** @type {__VLS_StyleScopedClasses['env-r-package']} */ ;
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "env-r-package-name" },
                        });
                        /** @type {__VLS_StyleScopedClasses['env-r-package-name']} */ ;
                        (pkg.name);
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "env-r-package-version" },
                        });
                        /** @type {__VLS_StyleScopedClasses['env-r-package-version']} */ ;
                        (pkg.version);
                        // @ts-ignore
                        [notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, notebook, environmentMutationActive, environmentMutationActive, environmentMutationActive, showRSection, rStateDotClass, rSyncStateLabel, rOperationRunning, rOperationRunning, rOperationDurationLabel, rOperationIsInit, rOperationIsInit, environmentOperation, environmentOperation, rOperationTail, rOperationTail, shortRLockHash, rLastSyncedLabel, newRPackage, newRPackageValid,];
                    }
                }
                else if (rPackagesEmptyMessage.value) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-r-empty" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-empty']} */ ;
                    (rPackagesEmptyMessage.value);
                }
                if (notebook.value.rEnvironment.packagesStatus === 'failed') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-r-error" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-r-error']} */ ;
                    (notebook.value.rEnvironment.packagesError || 'unknown error');
                }
            }
        }
        if (lastActionLabel.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-action" },
            });
            /** @type {__VLS_StyleScopedClasses['env-action']} */ ;
            (lastActionLabel.value);
        }
        if (environmentOperation.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-operation" },
            });
            /** @type {__VLS_StyleScopedClasses['env-operation']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-operation-header" },
            });
            /** @type {__VLS_StyleScopedClasses['env-operation-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
            (__VLS_unwrap(operationTitle, {})[0]);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "env-operation-status" },
                ...{ class: (__VLS_unwrap(operationStatusClass, {})[0]) },
            });
            /** @type {__VLS_StyleScopedClasses['env-operation-status']} */ ;
            (__VLS_unwrap(operationStatusLabel, {})[0]);
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-operation-command" },
            });
            /** @type {__VLS_StyleScopedClasses['env-operation-command']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (environmentOperation.value.command);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "env-operation-duration" },
            });
            /** @type {__VLS_StyleScopedClasses['env-operation-duration']} */ ;
            (__VLS_unwrap(operationDurationLabel, {})[0]);
            if (operationPhaseLabel.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-operation-phase" },
                });
                /** @type {__VLS_StyleScopedClasses['env-operation-phase']} */ ;
                (operationPhaseLabel.value);
            }
            if (environmentOperation.value.stdout || environmentOperation.value.stderr) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.details, __VLS_intrinsics.details)({
                    ...{ class: "env-operation-log" },
                });
                /** @type {__VLS_StyleScopedClasses['env-operation-log']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.summary, __VLS_intrinsics.summary)({});
                if (environmentOperation.value.stdout) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-operation-stream" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-operation-stream']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
                    (environmentOperation.value.stdout);
                    if (environmentOperation.value.stdoutTruncated) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                            ...{ class: "env-operation-note" },
                        });
                        /** @type {__VLS_StyleScopedClasses['env-operation-note']} */ ;
                    }
                }
                if (environmentOperation.value.stderr) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "env-operation-stream" },
                    });
                    /** @type {__VLS_StyleScopedClasses['env-operation-stream']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
                    __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({});
                    (environmentOperation.value.stderr);
                    if (environmentOperation.value.stderrTruncated) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                            ...{ class: "env-operation-note" },
                        });
                        /** @type {__VLS_StyleScopedClasses['env-operation-note']} */ ;
                    }
                }
            }
        }
        if (recentEnvironmentOperations.value.length > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-history" },
            });
            /** @type {__VLS_StyleScopedClasses['env-history']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-history-header" },
            });
            /** @type {__VLS_StyleScopedClasses['env-history-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "env-history-list" },
            });
            /** @type {__VLS_StyleScopedClasses['env-history-list']} */ ;
            const __VLS_19 = __VLS_tryAsConstant((recentEnvironmentOperations.value));
            for (const [operation] of __VLS_vFor(__VLS_nonNull(__VLS_19))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    key: (operation.id),
                    ...{ class: "env-history-item" },
                });
                /** @type {__VLS_StyleScopedClasses['env-history-item']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-history-topline" },
                });
                /** @type {__VLS_StyleScopedClasses['env-history-topline']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (operation.command);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "env-operation-status" },
                    ...{ class: (`operation-${operation.status}`) },
                });
                /** @type {__VLS_StyleScopedClasses['env-operation-status']} */ ;
                (operation.status);
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "env-history-meta" },
                });
                /** @type {__VLS_StyleScopedClasses['env-history-meta']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (operationTimestampLabel(operation.finishedAt || operation.startedAt));
                if (operation.durationMs != null) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                    (operation.durationMs);
                }
                if (operation.staleCellCount > 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                    (operation.staleCellCount);
                    (operation.staleCellCount === 1 ? '' : 's');
                }
                // @ts-ignore
                [notebook, notebook, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, environmentOperation, rPackagesEmptyMessage, rPackagesEmptyMessage, lastActionLabel, lastActionLabel, operationTitle, operationStatusClass, operationStatusLabel, operationDurationLabel, operationPhaseLabel, operationPhaseLabel, recentEnvironmentOperations, recentEnvironmentOperations,];
            }
        }
        if (environmentError.value || notebook.value.environment.syncError) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-error" },
            });
            /** @type {__VLS_StyleScopedClasses['env-error']} */ ;
            (environmentError.value || notebook.value.environment.syncError);
        }
        if (notebook.value.environment.syncNotice) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-notice" },
            });
            /** @type {__VLS_StyleScopedClasses['env-notice']} */ ;
            (notebook.value.environment.syncNotice);
        }
        if (environmentWarnings.value.length > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "env-warning" },
            });
            /** @type {__VLS_StyleScopedClasses['env-warning']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "env-warning-list" },
            });
            /** @type {__VLS_StyleScopedClasses['env-warning-list']} */ ;
            const __VLS_20 = __VLS_tryAsConstant((environmentWarnings.value));
            for (const [warning] of __VLS_vFor(__VLS_nonNull(__VLS_20))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    key: (warning),
                });
                (warning);
                // @ts-ignore
                [notebook, notebook, notebook, notebook, environmentError, environmentError, environmentWarnings, environmentWarnings,];
            }
        }
    }
    const __VLS_21 = PythonVersionModal;
    // @ts-ignore
    const __VLS_22 = __VLS_asFunctionalComponent1(__VLS_21, new {}({
        // @ts-ignore
        ...{ 'onClose': {} },
        // @ts-ignore
        ...{ 'onConfirm': {} },
        // @ts-ignore
        open: (__VLS_unwrap(pythonModalOpen, {})[0]),
        // @ts-ignore
        available: (__VLS_unwrap(pythonAvailable, {})[0]),
        // @ts-ignore
        current: (notebook.value.environment.requestedPythonVersion || ''),
        // @ts-ignore
        busy: (__VLS_unwrap(pythonModalBusy, {})[0]),
        // @ts-ignore
        errorMessage: (__VLS_unwrap(pythonModalError, {})[0]),
    }));
    const __VLS_23 = __VLS_22({
        ...{ 'onClose': {} },
        ...{ 'onConfirm': {} },
        open: (__VLS_unwrap(pythonModalOpen, {})[0]),
        available: (__VLS_unwrap(pythonAvailable, {})[0]),
        current: (notebook.value.environment.requestedPythonVersion || ''),
        busy: (__VLS_unwrap(pythonModalBusy, {})[0]),
        errorMessage: (__VLS_unwrap(pythonModalError, {})[0]),
    }, ...__VLS_functionalComponentArgsRest(__VLS_22));
    let __VLS_26;
    const __VLS_27 = {
        /** @type {typeof __VLS_26.close} */
        onClose: (closePythonModal),
    };
    void __VLS_27;
    const __VLS_28 = {
        /** @type {typeof __VLS_26.confirm} */
        onConfirm: (confirmPythonChange),
    };
    void __VLS_28;
    var __VLS_24;
    var __VLS_25;
    // @ts-ignore
    [notebook, pythonModalOpen, pythonAvailable, pythonModalBusy, pythonModalError,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
