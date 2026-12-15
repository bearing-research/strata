/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ref, watch } from 'vue';
import { editorWorkerTransport } from '../utils/notebookWorkers';
const { defineProps, defineEmits, withDefaults, } = {};
const props = withDefaults(defineProps(), {
    title: 'Registered Workers',
    compact: false,
    showEnabled: false,
    rowActions: false,
    readOnly: false,
    error: null,
});
const emit = defineEmits();
const draft = ref([]);
let nextDraftId = 0;
function nextLocalId() {
    nextDraftId += 1;
    return `worker-draft-${nextDraftId}`;
}
function toDraft(workers, previous = []) {
    const previousByName = new Map(previous
        .filter((worker) => worker.persistedName)
        .map((worker) => [worker.persistedName, worker]));
    return workers.map((worker) => ({
        localId: previousByName.get(worker.name)?.localId ?? nextLocalId(),
        persistedName: worker.name,
        name: worker.name,
        backend: worker.backend,
        editing: previousByName.get(worker.name)?.editing ?? !props.rowActions,
        enabled: worker.enabled !== false,
        runtimeId: worker.runtimeId ?? '',
        executorUrl: typeof worker.config?.url === 'string' ? worker.config.url : '',
        transport: editorWorkerTransport(worker.config?.transport),
        strataUrl: typeof worker.config?.strata_url === 'string' ? worker.config.strata_url : '',
        extraConfig: worker.config && typeof worker.config === 'object'
            ? Object.fromEntries(Object.entries(worker.config).filter(([key]) => !['url', 'transport', 'strata_url'].includes(key)))
            : {},
    }));
}
watch(() => props.workers, (workers) => {
    draft.value = toDraft(workers, draft.value);
}, { immediate: true, deep: true });
function addWorker() {
    draft.value.push({
        localId: nextLocalId(),
        persistedName: '',
        name: '',
        backend: 'executor',
        editing: true,
        enabled: true,
        runtimeId: '',
        executorUrl: '',
        transport: 'direct',
        strataUrl: '',
        extraConfig: {},
    });
}
function serializeWorker(worker) {
    const config = worker.backend === 'executor'
        ? {
            ...worker.extraConfig,
            ...(worker.executorUrl.trim() ? { url: worker.executorUrl.trim() } : {}),
            ...(worker.transport === 'signed' ? { transport: 'signed' } : {}),
            ...(worker.transport === 'signed' && worker.strataUrl.trim()
                ? { strata_url: worker.strataUrl.trim() }
                : {}),
        }
        : {};
    return {
        name: worker.name.trim(),
        backend: worker.backend,
        ...(props.showEnabled ? { enabled: worker.enabled } : {}),
        runtimeId: worker.runtimeId.trim() || null,
        config,
    };
}
function removeWorker(index) {
    const worker = draft.value[index];
    if (props.rowActions && worker.persistedName) {
        emit('removeOne', worker.persistedName);
        return;
    }
    draft.value.splice(index, 1);
}
function save() {
    emit('save', draft.value.map(serializeWorker).filter((worker) => worker.name));
}
function saveOne(index) {
    const worker = draft.value[index];
    const serialized = serializeWorker(worker);
    if (!serialized.name)
        return;
    const originalName = worker.persistedName || null;
    worker.persistedName = serialized.name;
    worker.editing = false;
    emit('saveOne', serialized, originalName);
}
function editWorker(index) {
    draft.value[index].editing = true;
}
function cancelEdit(index) {
    const worker = draft.value[index];
    if (!worker.persistedName) {
        draft.value.splice(index, 1);
        return;
    }
    const persisted = props.workers.find((candidate) => candidate.name === worker.persistedName);
    if (!persisted) {
        draft.value.splice(index, 1);
        return;
    }
    draft.value[index] = toDraft([persisted], [worker])[0];
}
const __VLS_defaults = {
    title: 'Registered Workers',
    compact: false,
    showEnabled: false,
    rowActions: false,
    readOnly: false,
    error: null,
};
void __VLS_defaults;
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
const __VLS_dotValueBindings = () => ({
    draft: {},
});
const __VLS_template = () => {
    const { draft } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['worker-list-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-add']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-save']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-save-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-remove']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-enabled-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-list-row']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "worker-list-editor" },
        ...{ class: ({ compact: __VLS_ctx.compact, 'show-enabled': __VLS_ctx.showEnabled }) },
    });
    /** @type {__VLS_StyleScopedClasses['worker-list-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['show-enabled']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "worker-list-header" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-list-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "worker-list-title" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-list-title']} */ ;
    (__VLS_ctx.title);
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addWorker) },
            ...{ class: "worker-list-add" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-add']} */ ;
    }
    if (draft.value.length === 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-list-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-empty']} */ ;
        (__VLS_ctx.readOnly ? 'No notebook workers configured' : 'No workers configured yet');
    }
    const __VLS_0 = __VLS_tryAsConstant((draft.value));
    for (const [worker, index] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (worker.localId),
            ...{ class: "worker-list-entry" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-entry']} */ ;
        if (__VLS_ctx.rowActions && !worker.editing) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-list-summary" },
                ...{ class: ({ 'show-enabled': __VLS_ctx.showEnabled }) },
            });
            /** @type {__VLS_StyleScopedClasses['worker-list-summary']} */ ;
            /** @type {__VLS_StyleScopedClasses['show-enabled']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-summary-main" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-summary-main']} */ ;
            if (__VLS_ctx.showEnabled) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                    ...{ class: "worker-enabled-toggle" },
                });
                /** @type {__VLS_StyleScopedClasses['worker-enabled-toggle']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    type: "checkbox",
                    disabled: (true),
                });
                (worker.enabled);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (worker.enabled ? 'enabled' : 'disabled');
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({
                ...{ class: "worker-summary-name" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-summary-name']} */ ;
            (worker.name || 'unnamed worker');
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "worker-summary-meta" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-summary-meta']} */ ;
            (worker.backend);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "worker-summary-meta" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-summary-meta']} */ ;
            (worker.backend === 'executor' ? worker.transport : 'local');
            if (worker.runtimeId) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "worker-summary-meta" },
                });
                /** @type {__VLS_StyleScopedClasses['worker-summary-meta']} */ ;
                (worker.runtimeId);
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-row-actions" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-row-actions']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(__VLS_ctx.rowActions && !worker.editing))
                            throw 0;
                        return (editWorker(index));
                        // @ts-ignore
                        [compact, showEnabled, showEnabled, showEnabled, title, readOnly, readOnly, draft, draft, rowActions,];
                    } },
                ...{ class: "worker-list-save-row" },
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-list-save-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(__VLS_ctx.rowActions && !worker.editing))
                            throw 0;
                        return (removeWorker(index));
                        // @ts-ignore
                        [readOnly,];
                    } },
                ...{ class: "worker-list-remove" },
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-list-remove']} */ ;
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-list-row" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-list-row']} */ ;
            if (__VLS_ctx.showEnabled) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                    ...{ class: "worker-enabled-toggle" },
                });
                /** @type {__VLS_StyleScopedClasses['worker-enabled-toggle']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    type: "checkbox",
                    disabled: (__VLS_ctx.readOnly),
                });
                (worker.enabled);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                (worker.enabled ? 'enabled' : 'disabled');
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (worker.name),
                ...{ class: "worker-input" },
                type: "text",
                placeholder: "name",
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
                value: (worker.backend),
                ...{ class: "worker-input" },
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                value: "local",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                value: "executor",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (worker.runtimeId),
                ...{ class: "worker-input" },
                type: "text",
                placeholder: "runtime id (optional)",
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (worker.executorUrl),
                ...{ class: "worker-input" },
                type: "text",
                placeholder: "executor url (executor only)",
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
                value: (worker.transport),
                ...{ class: "worker-input" },
                disabled: (__VLS_ctx.readOnly || worker.backend !== 'executor'),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                value: "direct",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                value: "signed",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (worker.strataUrl),
                ...{ class: "worker-input" },
                type: "text",
                placeholder: "strata url (signed only, optional)",
                disabled: (__VLS_ctx.readOnly || worker.backend !== 'executor' || worker.transport !== 'signed'),
            });
            /** @type {__VLS_StyleScopedClasses['worker-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-row-actions" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-row-actions']} */ ;
            if (__VLS_ctx.rowActions) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(__VLS_ctx.rowActions && !worker.editing))
                                throw 0;
                            if (!(__VLS_ctx.rowActions))
                                throw 0;
                            return (saveOne(index));
                            // @ts-ignore
                            [showEnabled, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, rowActions,];
                        } },
                    ...{ class: "worker-list-save-row" },
                    disabled: (__VLS_ctx.readOnly),
                });
                /** @type {__VLS_StyleScopedClasses['worker-list-save-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(__VLS_ctx.rowActions && !worker.editing))
                                throw 0;
                            if (!(__VLS_ctx.rowActions))
                                throw 0;
                            return (cancelEdit(index));
                            // @ts-ignore
                            [readOnly,];
                        } },
                    ...{ class: "worker-list-remove" },
                    disabled: (__VLS_ctx.readOnly),
                });
                /** @type {__VLS_StyleScopedClasses['worker-list-remove']} */ ;
                (worker.persistedName ? 'Cancel' : '×');
            }
            else if (!__VLS_ctx.readOnly) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(__VLS_ctx.rowActions && !worker.editing))
                                throw 0;
                            if (!!(__VLS_ctx.rowActions))
                                throw 0;
                            if (!(!__VLS_ctx.readOnly))
                                throw 0;
                            return (removeWorker(index));
                            // @ts-ignore
                            [readOnly, readOnly,];
                        } },
                    ...{ class: "worker-list-remove" },
                });
                /** @type {__VLS_StyleScopedClasses['worker-list-remove']} */ ;
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "worker-list-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['worker-list-hint']} */ ;
            if (worker.backend === 'executor' && worker.transport === 'signed') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            }
            else if (worker.backend === 'executor') {
            }
            else {
            }
        }
        // @ts-ignore
        [];
    }
    if (!__VLS_ctx.readOnly && !__VLS_ctx.rowActions) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-list-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "worker-list-save" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-save']} */ ;
    }
    if (__VLS_ctx.error) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-list-error" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-list-error']} */ ;
        (__VLS_ctx.error);
    }
    // @ts-ignore
    [readOnly, rowActions, error, error,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
