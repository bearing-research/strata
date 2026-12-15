/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { computed, ref, watch } from 'vue';
import { workerTransportLabel } from '../utils/notebookWorkers';
const { defineProps, defineEmits, withDefaults, } = {};
const props = withDefaults(defineProps(), {
    title: 'Worker',
    compact: false,
    readOnly: false,
    options: () => [],
    error: null,
});
const emit = defineEmits();
const draft = ref('');
watch(() => props.worker, (worker) => {
    draft.value = worker ?? '';
}, { immediate: true });
const normalizedOptions = computed(() => {
    const options = props.options.filter((option) => option.name !== 'local');
    if (draft.value && !options.some((option) => option.name === draft.value)) {
        options.push({
            name: draft.value,
            backend: 'executor',
            runtimeId: null,
            config: {},
            health: 'unavailable',
            source: 'referenced',
            allowed: false,
        });
    }
    return options;
});
const selectedOption = computed(() => normalizedOptions.value.find((option) => option.name === draft.value) ?? null);
const canSave = computed(() => {
    if (!draft.value.trim())
        return true;
    const option = selectedOption.value;
    if (!option)
        return true;
    if (option.allowed === false)
        return false;
    if (option.backend === 'executor' && option.health === 'unavailable')
        return false;
    return true;
});
function save() {
    if (!canSave.value)
        return;
    const normalized = draft.value.trim();
    emit('save', normalized || null);
}
function healthLabel(health) {
    switch (health) {
        case 'healthy':
            return 'healthy';
        case 'unavailable':
            return 'missing';
        default:
            return 'unknown';
    }
}
function sourceLabel(option) {
    switch (option.source) {
        case 'server':
            return 'server';
        case 'notebook':
            return 'notebook';
        case 'referenced':
            return 'referenced';
        default:
            return option.backend;
    }
}
const __VLS_defaults = {
    title: 'Worker',
    compact: false,
    readOnly: false,
    options: () => [],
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
void {};
void {};
void {};
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    canSave: {},
    draft: {},
    selectedOption: {},
});
const __VLS_template = () => {
    const { canSave, draft, selectedOption } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['worker-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['worker-save']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "worker-editor" },
        ...{ class: ({ compact: __VLS_ctx.compact }) },
    });
    /** @type {__VLS_StyleScopedClasses['worker-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "worker-editor-header" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-editor-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "worker-editor-title" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-editor-title']} */ ;
    (__VLS_ctx.title);
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "worker-row" },
    });
    /** @type {__VLS_StyleScopedClasses['worker-row']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
        value: (draft.value),
        ...{ class: "worker-select" },
        disabled: (__VLS_ctx.readOnly),
    });
    /** @type {__VLS_StyleScopedClasses['worker-select']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
        value: "",
    });
    const __VLS_0 = __VLS_tryAsConstant((__VLS_unwrap(normalizedOptions, {})[0]));
    for (const [option] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            key: (option.name),
            value: (option.name),
        });
        (option.name);
        (sourceLabel(option));
        (__VLS_unwrap(workerTransportLabel, {})[0](option));
        (healthLabel(option.health));
        (option.allowed === false ? ' · blocked' : '');
        // @ts-ignore
        [compact, title, draft, readOnly, normalizedOptions, workerTransportLabel,];
    }
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "worker-save" },
            disabled: (!canSave.value),
        });
        /** @type {__VLS_StyleScopedClasses['worker-save']} */ ;
    }
    if (draft.value && selectedOption.value?.allowed === false) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-hint worker-hint-warning" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-hint']} */ ;
        /** @type {__VLS_StyleScopedClasses['worker-hint-warning']} */ ;
    }
    else if (draft.value && selectedOption.value?.backend === 'executor' && selectedOption.value?.health === 'unavailable') {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-hint worker-hint-warning" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-hint']} */ ;
        /** @type {__VLS_StyleScopedClasses['worker-hint-warning']} */ ;
    }
    else if (draft.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-hint']} */ ;
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-hint']} */ ;
    }
    if (__VLS_ctx.error) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "worker-error" },
        });
        /** @type {__VLS_StyleScopedClasses['worker-error']} */ ;
        (__VLS_ctx.error);
    }
    // @ts-ignore
    [draft, draft, draft, readOnly, canSave, selectedOption, selectedOption, selectedOption, error, error,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
