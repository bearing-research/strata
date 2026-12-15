/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { X } from '@lucide/vue';
import { ref, watch } from 'vue';
import { envDraftRows, envPayload } from '../utils/envMask';
const { defineProps, defineEmits, withDefaults, } = {};
const _SENSITIVE_PATTERNS = ['KEY', 'SECRET', 'TOKEN', 'PASSWORD', 'CREDENTIAL'];
function isSensitiveKey(key) {
    const upper = key.toUpperCase();
    return _SENSITIVE_PATTERNS.some((p) => upper.includes(p));
}
const props = withDefaults(defineProps(), {
    title: 'Environment Variables',
    envSources: () => ({}),
    compact: false,
    readOnly: false,
});
function sourceLabel(key) {
    const source = props.envSources?.[key];
    if (!source || source === 'manual')
        return null;
    return source;
}
const emit = defineEmits();
const draft = ref([]);
let nextEnvRowId = 0;
function nextLocalId() {
    nextEnvRowId += 1;
    return `env-row-${nextEnvRowId}`;
}
watch(() => props.env, (env) => {
    draft.value = envDraftRows(env || {}).map((row, index) => ({
        ...row,
        localId: draft.value[index]?.localId ?? nextLocalId(),
    }));
}, { immediate: true, deep: true });
function addRow() {
    draft.value.push({ localId: nextLocalId(), key: '', value: '', maskedKey: null });
}
function removeRow(index) {
    draft.value.splice(index, 1);
}
function save() {
    emit('save', envPayload(draft.value));
}
const __VLS_defaults = {
    title: 'Environment Variables',
    envSources: () => ({}),
    compact: false,
    readOnly: false,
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
    /** @type {__VLS_StyleScopedClasses['env-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-add']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-save']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-remove']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-key-cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['env-key']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "env-editor" },
        ...{ class: ({ compact: __VLS_ctx.compact }) },
    });
    /** @type {__VLS_StyleScopedClasses['env-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "env-editor-header" },
    });
    /** @type {__VLS_StyleScopedClasses['env-editor-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "env-editor-title" },
    });
    /** @type {__VLS_StyleScopedClasses['env-editor-title']} */ ;
    (__VLS_ctx.title);
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addRow) },
            ...{ class: "env-add" },
        });
        /** @type {__VLS_StyleScopedClasses['env-add']} */ ;
    }
    if (draft.value.length === 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['env-empty']} */ ;
        (__VLS_ctx.readOnly ? 'No annotation env vars' : 'No env vars configured');
    }
    const __VLS_0 = __VLS_tryAsConstant((draft.value));
    for (const [row, index] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (row.localId),
            ...{ class: "env-row" },
        });
        /** @type {__VLS_StyleScopedClasses['env-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-key-cell" },
        });
        /** @type {__VLS_StyleScopedClasses['env-key-cell']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            value: (row.key),
            ...{ class: "env-input env-key" },
            type: "text",
            placeholder: "KEY",
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['env-input']} */ ;
        /** @type {__VLS_StyleScopedClasses['env-key']} */ ;
        if (sourceLabel(row.key)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "env-source-badge" },
                title: (`Value fetched from ${sourceLabel(row.key)}. An edit here overrides it and is saved to notebook.toml (secret-looking names blanked).`),
            });
            /** @type {__VLS_StyleScopedClasses['env-source-badge']} */ ;
            (sourceLabel(row.key));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            ...{ class: "env-input env-value" },
            type: (isSensitiveKey(row.key) || row.maskedKey ? 'password' : 'text'),
            placeholder: (row.maskedKey ? 'set (hidden); type to replace' : 'value'),
            disabled: (__VLS_ctx.readOnly),
        });
        (row.value);
        /** @type {__VLS_StyleScopedClasses['env-input']} */ ;
        /** @type {__VLS_StyleScopedClasses['env-value']} */ ;
        if (!__VLS_ctx.readOnly) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(!__VLS_ctx.readOnly))
                            throw 0;
                        return (removeRow(index));
                        // @ts-ignore
                        [compact, title, readOnly, readOnly, readOnly, readOnly, readOnly, draft, draft,];
                    } },
                ...{ class: "env-remove" },
                'aria-label': "Remove variable",
            });
            /** @type {__VLS_StyleScopedClasses['env-remove']} */ ;
            let __VLS_1;
            /** @ts-ignore @type { | typeof X} */
            X;
            // @ts-ignore
            const __VLS_2 = __VLS_asFunctionalComponent1(__VLS_1, new {}({}));
            const __VLS_3 = __VLS_2({}, ...__VLS_functionalComponentArgsRest(__VLS_2));
        }
        // @ts-ignore
        [];
    }
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "env-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['env-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "env-save" },
        });
        /** @type {__VLS_StyleScopedClasses['env-save']} */ ;
    }
    // @ts-ignore
    [readOnly,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
