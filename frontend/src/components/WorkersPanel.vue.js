/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { summarizeWorkerCatalog, workerAttentionReason, workerNeedsAttention, workerTransportLabel, } from '../utils/notebookWorkers';
import WorkerConfigEditor from './WorkerConfigEditor.vue';
import WorkerListEditor from './WorkerListEditor.vue';
const { defineProps, } = {};
const { notebook, connected, availableWorkers, workerDefinitionsEditable, serviceMode, serverManagedWorkers, serverWorkerRegistryAvailable, serverWorkerRegistryLoading, workerHealthLoading, workerHealthCheckedAt, notebookWorkerError, workerRegistryError, serverWorkerRegistryError, fetchWorkers, ensureWorkersLoaded, updateNotebookWorkerAction, updateNotebookWorkersAction, updateServerWorkerRegistryAction, saveServerWorkerAction, deleteServerWorkerAction, updateServerWorkerEnabledAction, refreshServerWorkerAction, isServerWorkerActionLoading, } = useNotebook();
const props = defineProps();
const showPanel = ref(false);
const workerLabel = computed(() => notebook.worker || 'local');
const registryManagedByServer = computed(() => !workerDefinitionsEditable.value);
const canEditServerRegistry = computed(() => registryManagedByServer.value && serverWorkerRegistryAvailable.value);
const workerModeLabel = computed(() => (serviceMode.value ? 'Service mode' : 'Personal mode'));
const workerModeTitle = computed(() => registryManagedByServer.value
    ? 'This notebook selects from a shared server-managed worker catalog.'
    : 'This notebook owns its worker catalog and stores it beside the notebook.');
const workerModeDescription = computed(() => {
    if (!registryManagedByServer.value) {
        return 'Use this mode for local notebook work, ad hoc executor URLs, and notebook-specific worker definitions.';
    }
    if (canEditServerRegistry.value) {
        return 'This browser has notebook-worker admin access, so it can edit the shared catalog as well as choose a notebook default.';
    }
    return 'This notebook can choose from the shared catalog below, but only an admin can change worker definitions or enable and disable workers.';
});
const lastCheckedLabel = computed(() => {
    if (!workerHealthCheckedAt.value) {
        return 'Not checked yet';
    }
    return new Date(workerHealthCheckedAt.value).toLocaleTimeString([], {
        hour: 'numeric',
        minute: '2-digit',
        second: '2-digit',
    });
});
function workerCheckedLabel(rawCheckedAt) {
    if (!rawCheckedAt)
        return 'not checked';
    return new Date(rawCheckedAt).toLocaleTimeString([], {
        hour: 'numeric',
        minute: '2-digit',
        second: '2-digit',
    });
}
function workerProbeLabel(count) {
    if (!count)
        return 'no probes yet';
    return count === 1 ? '1 probe' : `${count} probes`;
}
function workerDurationLabel(rawDuration) {
    if (typeof rawDuration !== 'number' || !Number.isFinite(rawDuration)) {
        return 'latency unknown';
    }
    return `${rawDuration} ms`;
}
function workerHistoryLabel(entry) {
    const duration = workerDurationLabel(entry.durationMs);
    return `${workerCheckedLabel(entry.checkedAt)} ${entry.health} · ${duration}`;
}
function workerHistoryTitle(entry) {
    return entry.error ? `${workerHistoryLabel(entry)}\n${entry.error}` : workerHistoryLabel(entry);
}
const workerSummary = computed(() => summarizeWorkerCatalog(availableWorkers.value));
function workerAttentionSeverity(worker) {
    if (worker.enabled === false || worker.allowed === false)
        return 4;
    if (worker.health === 'unavailable')
        return 3;
    if ((worker.consecutiveFailures ?? 0) > 0)
        return 2;
    if (worker.lastError)
        return 1;
    return 0;
}
const attentionWorkers = computed(() => [...availableWorkers.value]
    .filter((worker) => workerNeedsAttention(worker))
    .sort((left, right) => {
    const severityDelta = workerAttentionSeverity(right) - workerAttentionSeverity(left);
    if (severityDelta !== 0)
        return severityDelta;
    return left.name.localeCompare(right.name);
}));
function workerAttentionLabel(worker) {
    return workerAttentionReason(worker) || 'Needs attention';
}
watch(showPanel, (open) => {
    if (open) {
        void ensureWorkersLoaded();
    }
});
watch(() => props.attention, (needed) => {
    if (needed)
        showPanel.value = true;
}, { immediate: true });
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
const __VLS_dotValueBindings = () => ({
    showPanel: {},
    connected: {},
    workerHealthLoading: {},
    availableWorkers: {},
    workerSummary: {},
    registryManagedByServer: {},
    notebook: {},
    workerDefinitionsEditable: {},
    canEditServerRegistry: {},
    attentionWorkers: {},
});
const __VLS_template = () => {
    const { showPanel, connected, workerHealthLoading, availableWorkers, workerSummary, registryManagedByServer, notebook, workerDefinitionsEditable, canEditServerRegistry, attentionWorkers } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['workers-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-mode-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-mode-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-summary-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-action']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-history-chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['unhealthy']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-history-chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['unknown']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-attention-card']} */ ;
    /** @type {__VLS_StyleScopedClasses['workers-catalog-actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "workers-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['workers-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "workers-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['workers-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "worker-label" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-label']} */ ;
    (__VLS_unwrap(workerLabel, {})[0]);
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
            ...{ class: "workers-content" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "workers-health-row" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-health-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "workers-health-text" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-health-text']} */ ;
        (__VLS_unwrap(lastCheckedLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(showPanel.value))
                        throw 0;
                    return (__VLS_unwrap(fetchWorkers, {})[0](true));
                    // @ts-ignore
                    [showPanel, showPanel, workerLabel, lastCheckedLabel, fetchWorkers,];
                } },
            ...{ class: "workers-refresh" },
            disabled: (!connected.value || workerHealthLoading.value),
        });
        /** @type {__VLS_StyleScopedClasses['workers-refresh']} */ ;
        (workerHealthLoading.value ? 'Refreshing…' : 'Refresh health');
        if (availableWorkers.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-summary-grid" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-grid']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-summary-card" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-card']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-label" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({
                ...{ class: "workers-summary-value" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-value']} */ ;
            (workerSummary.value.total);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-detail']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-summary-card" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-card']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-label" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({
                ...{ class: "workers-summary-value" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-value']} */ ;
            (workerSummary.value.healthy);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-detail']} */ ;
            (workerSummary.value.unavailable);
            (workerSummary.value.unknown);
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-summary-card" },
                ...{ class: ({ attention: workerSummary.value.attention > 0 }) },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-card']} */ ;
            /** @type {__VLS_StyleScopedClasses['attention']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-label" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({
                ...{ class: "workers-summary-value" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-value']} */ ;
            (workerSummary.value.attention);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "workers-summary-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-summary-detail']} */ ;
            (workerSummary.value.disabled);
            (workerSummary.value.blocked);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "workers-mode-card" },
            ...{ class: ({
                    service: registryManagedByServer.value,
                    personal: !registryManagedByServer.value,
                }) },
        });
        /** @type {__VLS_StyleScopedClasses['workers-mode-card']} */ ;
        /** @type {__VLS_StyleScopedClasses['service']} */ ;
        /** @type {__VLS_StyleScopedClasses['personal']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "workers-mode-header" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-mode-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "workers-mode-eyebrow" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-mode-eyebrow']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "workers-mode-badge" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-mode-badge']} */ ;
        (__VLS_unwrap(workerModeLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "workers-mode-title" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-mode-title']} */ ;
        (__VLS_unwrap(workerModeTitle, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "workers-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-copy']} */ ;
        (__VLS_unwrap(workerModeDescription, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "workers-copy workers-copy-muted" },
        });
        /** @type {__VLS_StyleScopedClasses['workers-copy']} */ ;
        /** @type {__VLS_StyleScopedClasses['workers-copy-muted']} */ ;
        const __VLS_10 = WorkerConfigEditor;
        // @ts-ignore
        const __VLS_11 = __VLS_asFunctionalComponent1(__VLS_10, new {}({
            // @ts-ignore
            ...{ 'onSave': {} },
            // @ts-ignore
            worker: (notebook.value.worker),
            // @ts-ignore
            options: (availableWorkers.value),
            // @ts-ignore
            title: "Notebook Default Worker",
            // @ts-ignore
            readOnly: (!connected.value),
            // @ts-ignore
            error: (__VLS_unwrap(notebookWorkerError, {})[0]),
        }));
        const __VLS_12 = __VLS_11({
            ...{ 'onSave': {} },
            worker: (notebook.value.worker),
            options: (availableWorkers.value),
            title: "Notebook Default Worker",
            readOnly: (!connected.value),
            error: (__VLS_unwrap(notebookWorkerError, {})[0]),
        }, ...__VLS_functionalComponentArgsRest(__VLS_11));
        let __VLS_15;
        const __VLS_16 = {
            /** @type {typeof __VLS_15.save} */
            onSave: (__VLS_unwrap(updateNotebookWorkerAction, {})[0]),
        };
        void __VLS_16;
        var __VLS_13;
        var __VLS_14;
        if (workerDefinitionsEditable.value) {
            const __VLS_17 = WorkerListEditor;
            // @ts-ignore
            const __VLS_18 = __VLS_asFunctionalComponent1(__VLS_17, new {}({
                // @ts-ignore
                ...{ 'onSave': {} },
                // @ts-ignore
                workers: (notebook.value.workers),
                // @ts-ignore
                title: "Notebook Worker Catalog",
                // @ts-ignore
                readOnly: (!connected.value || !workerDefinitionsEditable.value),
                // @ts-ignore
                error: (__VLS_unwrap(workerRegistryError, {})[0]),
            }));
            const __VLS_19 = __VLS_18({
                ...{ 'onSave': {} },
                workers: (notebook.value.workers),
                title: "Notebook Worker Catalog",
                readOnly: (!connected.value || !workerDefinitionsEditable.value),
                error: (__VLS_unwrap(workerRegistryError, {})[0]),
            }, ...__VLS_functionalComponentArgsRest(__VLS_18));
            let __VLS_22;
            const __VLS_23 = {
                /** @type {typeof __VLS_22.save} */
                onSave: (__VLS_unwrap(updateNotebookWorkersAction, {})[0]),
            };
            void __VLS_23;
            var __VLS_20;
            var __VLS_21;
        }
        else if (canEditServerRegistry.value) {
            const __VLS_24 = WorkerListEditor;
            // @ts-ignore
            const __VLS_25 = __VLS_asFunctionalComponent1(__VLS_24, new {}({
                // @ts-ignore
                ...{ 'onSave': {} },
                // @ts-ignore
                ...{ 'onSaveOne': {} },
                // @ts-ignore
                ...{ 'onRemoveOne': {} },
                // @ts-ignore
                workers: (__VLS_unwrap(serverManagedWorkers, {})[0]),
                // @ts-ignore
                title: "Server Worker Catalog",
                // @ts-ignore
                showEnabled: (true),
                // @ts-ignore
                rowActions: (true),
                // @ts-ignore
                readOnly: (!connected.value || __VLS_unwrap(serverWorkerRegistryLoading, {})[0]),
                // @ts-ignore
                error: (__VLS_unwrap(serverWorkerRegistryError, {})[0]),
            }));
            const __VLS_26 = __VLS_25({
                ...{ 'onSave': {} },
                ...{ 'onSaveOne': {} },
                ...{ 'onRemoveOne': {} },
                workers: (__VLS_unwrap(serverManagedWorkers, {})[0]),
                title: "Server Worker Catalog",
                showEnabled: (true),
                rowActions: (true),
                readOnly: (!connected.value || __VLS_unwrap(serverWorkerRegistryLoading, {})[0]),
                error: (__VLS_unwrap(serverWorkerRegistryError, {})[0]),
            }, ...__VLS_functionalComponentArgsRest(__VLS_25));
            let __VLS_29;
            const __VLS_30 = {
                /** @type {typeof __VLS_29.save} */
                onSave: (__VLS_unwrap(updateServerWorkerRegistryAction, {})[0]),
            };
            void __VLS_30;
            const __VLS_31 = {
                /** @type {typeof __VLS_29.saveOne} */
                onSaveOne: (__VLS_unwrap(saveServerWorkerAction, {})[0]),
            };
            void __VLS_31;
            const __VLS_32 = {
                /** @type {typeof __VLS_29.removeOne} */
                onRemoveOne: (__VLS_unwrap(deleteServerWorkerAction, {})[0]),
            };
            void __VLS_32;
            var __VLS_27;
            var __VLS_28;
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-copy workers-copy-muted" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-copy']} */ ;
            /** @type {__VLS_StyleScopedClasses['workers-copy-muted']} */ ;
        }
        if (availableWorkers.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-catalog" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-catalog']} */ ;
            if (attentionWorkers.value.length) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "workers-attention" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-attention']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "workers-catalog-title" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-title']} */ ;
                const __VLS_33 = __VLS_tryAsConstant((attentionWorkers.value));
                for (const [worker] of __VLS_vFor(__VLS_nonNull(__VLS_33))) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        key: (`attention-${worker.name}`),
                        ...{ class: "workers-attention-card" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-attention-card']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-attention-main" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-attention-main']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-attention-row" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-attention-row']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    (worker.name);
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-meta" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                    (worker.backend);
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-meta" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                    (worker.transport || __VLS_unwrap(workerTransportLabel, {})[0](worker));
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-meta" },
                        ...{ class: ({
                                unhealthy: worker.health === 'unavailable',
                                unknown: worker.health === 'unknown',
                                warming: worker.health === 'warming',
                            }) },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                    /** @type {__VLS_StyleScopedClasses['unhealthy']} */ ;
                    /** @type {__VLS_StyleScopedClasses['unknown']} */ ;
                    /** @type {__VLS_StyleScopedClasses['warming']} */ ;
                    (worker.health);
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-attention-reason" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-attention-reason']} */ ;
                    (workerAttentionLabel(worker));
                    if (canEditServerRegistry.value && worker.source === 'server') {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                            ...{ class: "workers-catalog-actions" },
                        });
                        /** @type {__VLS_StyleScopedClasses['workers-catalog-actions']} */ ;
                        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                            ...{ onClick: (...[$event]) => {
                                    void $event;
                                    if (!(showPanel.value))
                                        throw 0;
                                    if (!(availableWorkers.value.length))
                                        throw 0;
                                    if (!(attentionWorkers.value.length))
                                        throw 0;
                                    if (!(canEditServerRegistry.value && worker.source === 'server'))
                                        throw 0;
                                    return (__VLS_unwrap(refreshServerWorkerAction, {})[0](worker.name));
                                    // @ts-ignore
                                    [connected, connected, connected, connected, workerHealthLoading, workerHealthLoading, availableWorkers, availableWorkers, availableWorkers, workerSummary, workerSummary, workerSummary, workerSummary, workerSummary, workerSummary, workerSummary, workerSummary, registryManagedByServer, registryManagedByServer, workerModeLabel, workerModeTitle, workerModeDescription, notebook, notebook, notebookWorkerError, updateNotebookWorkerAction, workerDefinitionsEditable, workerDefinitionsEditable, workerRegistryError, updateNotebookWorkersAction, canEditServerRegistry, canEditServerRegistry, serverManagedWorkers, serverWorkerRegistryLoading, serverWorkerRegistryError, updateServerWorkerRegistryAction, saveServerWorkerAction, deleteServerWorkerAction, attentionWorkers, attentionWorkers, workerTransportLabel, refreshServerWorkerAction,];
                                } },
                            ...{ class: "workers-action" },
                            disabled: (!connected.value || __VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)),
                        });
                        /** @type {__VLS_StyleScopedClasses['workers-action']} */ ;
                        (__VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name) ? 'Refreshing…' : 'Refresh');
                        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                            ...{ onClick: (...[$event]) => {
                                    void $event;
                                    if (!(showPanel.value))
                                        throw 0;
                                    if (!(availableWorkers.value.length))
                                        throw 0;
                                    if (!(attentionWorkers.value.length))
                                        throw 0;
                                    if (!(canEditServerRegistry.value && worker.source === 'server'))
                                        throw 0;
                                    return (__VLS_unwrap(updateServerWorkerEnabledAction, {})[0](worker.name, worker.enabled === false));
                                    // @ts-ignore
                                    [connected, isServerWorkerActionLoading, isServerWorkerActionLoading, updateServerWorkerEnabledAction,];
                                } },
                            ...{ class: "workers-action" },
                            disabled: (!connected.value || __VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)),
                        });
                        /** @type {__VLS_StyleScopedClasses['workers-action']} */ ;
                        (__VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)
                            ? 'Saving…'
                            : worker.enabled === false
                                ? 'Enable'
                                : 'Disable');
                    }
                    // @ts-ignore
                    [connected, isServerWorkerActionLoading, isServerWorkerActionLoading,];
                }
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "workers-catalog-title" },
            });
            /** @type {__VLS_StyleScopedClasses['workers-catalog-title']} */ ;
            const __VLS_34 = __VLS_tryAsConstant((availableWorkers.value));
            for (const [worker] of __VLS_vFor(__VLS_nonNull(__VLS_34))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (worker.name),
                    ...{ class: "workers-catalog-card" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-card']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "workers-catalog-row" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                (worker.name);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-meta" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                (worker.source || 'unknown');
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-meta" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                (worker.backend);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-meta" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                (worker.transport || __VLS_unwrap(workerTransportLabel, {})[0](worker));
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-meta" },
                    ...{ class: ({
                            unhealthy: worker.health === 'unavailable',
                            unknown: worker.health === 'unknown',
                        }) },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                /** @type {__VLS_StyleScopedClasses['unhealthy']} */ ;
                /** @type {__VLS_StyleScopedClasses['unknown']} */ ;
                (worker.health);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-meta" },
                    ...{ class: ({
                            disallowed: worker.allowed === false,
                            disabled: worker.enabled === false,
                        }) },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-meta']} */ ;
                /** @type {__VLS_StyleScopedClasses['disallowed']} */ ;
                /** @type {__VLS_StyleScopedClasses['disabled']} */ ;
                (worker.enabled === false
                    ? 'disabled'
                    : worker.allowed === false
                        ? 'not allowed'
                        : 'allowed');
                if (canEditServerRegistry.value && worker.source === 'server') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-catalog-actions" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-actions']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                        ...{ onClick: (...[$event]) => {
                                void $event;
                                if (!(showPanel.value))
                                    throw 0;
                                if (!(availableWorkers.value.length))
                                    throw 0;
                                if (!(canEditServerRegistry.value && worker.source === 'server'))
                                    throw 0;
                                return (__VLS_unwrap(refreshServerWorkerAction, {})[0](worker.name));
                                // @ts-ignore
                                [availableWorkers, canEditServerRegistry, workerTransportLabel, refreshServerWorkerAction,];
                            } },
                        ...{ class: "workers-action" },
                        disabled: (!connected.value || __VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)),
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-action']} */ ;
                    (__VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name) ? 'Refreshing…' : 'Refresh');
                    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                        ...{ onClick: (...[$event]) => {
                                void $event;
                                if (!(showPanel.value))
                                    throw 0;
                                if (!(availableWorkers.value.length))
                                    throw 0;
                                if (!(canEditServerRegistry.value && worker.source === 'server'))
                                    throw 0;
                                return (__VLS_unwrap(updateServerWorkerEnabledAction, {})[0](worker.name, worker.enabled === false));
                                // @ts-ignore
                                [connected, isServerWorkerActionLoading, isServerWorkerActionLoading, updateServerWorkerEnabledAction,];
                            } },
                        ...{ class: "workers-action" },
                        disabled: (!connected.value || __VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)),
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-action']} */ ;
                    (__VLS_unwrap(isServerWorkerActionLoading, {})[0](worker.name)
                        ? 'Saving…'
                        : worker.enabled === false
                            ? 'Enable'
                            : 'Disable');
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "workers-catalog-detail-row" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-detail-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-detail" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                (workerCheckedLabel(worker.healthCheckedAt));
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "workers-catalog-detail" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                (workerProbeLabel(worker.probeCount));
                if (worker.consecutiveFailures) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail unhealthy" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    /** @type {__VLS_StyleScopedClasses['unhealthy']} */ ;
                    (worker.consecutiveFailures);
                }
                if (worker.lastProbeDurationMs != null) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    (workerDurationLabel(worker.lastProbeDurationMs));
                }
                if (worker.healthUrl) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    (worker.healthUrl);
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "workers-catalog-detail-row" },
                });
                /** @type {__VLS_StyleScopedClasses['workers-catalog-detail-row']} */ ;
                if (worker.lastHealthyAt) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    (workerCheckedLabel(worker.lastHealthyAt));
                }
                if (worker.lastUnavailableAt) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    (workerCheckedLabel(worker.lastUnavailableAt));
                }
                if (worker.lastStatusChangeAt) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-detail" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-detail']} */ ;
                    (workerCheckedLabel(worker.lastStatusChangeAt));
                }
                if (worker.healthHistory && worker.healthHistory.length) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-catalog-history" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-history']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "workers-catalog-history-label" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-history-label']} */ ;
                    const __VLS_35 = __VLS_tryAsConstant((worker.healthHistory.slice(0, 4)));
                    for (const [entry] of __VLS_vFor(__VLS_nonNull(__VLS_35))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            key: (`${worker.name}-${entry.checkedAt}-${entry.health}`),
                            ...{ class: "workers-catalog-history-chip" },
                            ...{ class: ({
                                    unhealthy: entry.health === 'unavailable',
                                    unknown: entry.health === 'unknown',
                                }) },
                            title: (workerHistoryTitle(entry)),
                        });
                        /** @type {__VLS_StyleScopedClasses['workers-catalog-history-chip']} */ ;
                        /** @type {__VLS_StyleScopedClasses['unhealthy']} */ ;
                        /** @type {__VLS_StyleScopedClasses['unknown']} */ ;
                        (workerHistoryLabel(entry));
                        // @ts-ignore
                        [connected, isServerWorkerActionLoading, isServerWorkerActionLoading,];
                    }
                }
                if (worker.lastError) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "workers-catalog-error" },
                    });
                    /** @type {__VLS_StyleScopedClasses['workers-catalog-error']} */ ;
                    (worker.lastError);
                }
                // @ts-ignore
                [];
            }
        }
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
