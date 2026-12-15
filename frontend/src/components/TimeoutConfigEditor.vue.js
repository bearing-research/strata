/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ref, watch } from 'vue';
const { defineProps, defineEmits, withDefaults, } = {};
const props = withDefaults(defineProps(), {
    title: 'Timeout',
    compact: false,
    readOnly: false,
});
const emit = defineEmits();
const draft = ref('');
watch(() => props.timeout, (timeout) => {
    draft.value = timeout == null ? '' : String(timeout);
}, { immediate: true });
function save() {
    const normalized = draft.value.trim();
    emit('save', normalized ? Number(normalized) : null);
}
const __VLS_defaults = {
    title: 'Timeout',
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
const __VLS_template = () => {
    void {};
    /** @type {__VLS_StyleScopedClasses['timeout-editor']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "timeout-editor" },
        ...{ class: ({ compact: __VLS_ctx.compact }) },
    });
    /** @type {__VLS_StyleScopedClasses['timeout-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "timeout-editor-title" },
    });
    /** @type {__VLS_StyleScopedClasses['timeout-editor-title']} */ ;
    (__VLS_ctx.title);
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "timeout-row" },
    });
    /** @type {__VLS_StyleScopedClasses['timeout-row']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        ...{ class: "timeout-input" },
        type: "number",
        min: "0",
        step: "0.1",
        placeholder: "default",
        disabled: (__VLS_ctx.readOnly),
    });
    (__VLS_unwrap(draft, {})[0]);
    /** @type {__VLS_StyleScopedClasses['timeout-input']} */ ;
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "timeout-save" },
        });
        /** @type {__VLS_StyleScopedClasses['timeout-save']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "timeout-hint" },
    });
    /** @type {__VLS_StyleScopedClasses['timeout-hint']} */ ;
    // @ts-ignore
    [compact, title, readOnly, readOnly, draft,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
