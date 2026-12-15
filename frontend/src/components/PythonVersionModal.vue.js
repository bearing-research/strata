/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ref, watch } from 'vue';
const { defineProps, defineEmits, } = {};
const props = defineProps();
const emit = defineEmits();
const selected = ref(props.current);
// Reset on re-open so a previous pick doesn't carry over.
watch(() => props.open, (isOpen) => {
    if (isOpen) {
        selected.value = props.current;
    }
});
function onConfirm() {
    if (props.busy)
        return;
    emit('confirm', selected.value);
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
const __VLS_dotValueBindings = () => ({
    selected: {},
});
const __VLS_template = () => {
    const { selected } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['pyver-select']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-confirm']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-confirm']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['pyver-confirm']} */ ;
    if (__VLS_ctx.open) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pyver-overlay" },
            role: "dialog",
            'aria-modal': "true",
        });
        /** @type {__VLS_StyleScopedClasses['pyver-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pyver-card" },
        });
        /** @type {__VLS_StyleScopedClasses['pyver-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pyver-title" },
        });
        /** @type {__VLS_StyleScopedClasses['pyver-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pyver-body" },
        });
        /** @type {__VLS_StyleScopedClasses['pyver-body']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "pyver-label" },
        });
        /** @type {__VLS_StyleScopedClasses['pyver-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (selected.value),
            ...{ class: "pyver-select" },
            disabled: (__VLS_ctx.busy),
        });
        /** @type {__VLS_StyleScopedClasses['pyver-select']} */ ;
        const __VLS_0 = __VLS_tryAsConstant((__VLS_ctx.available));
        for (const [version] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (version),
                value: (version),
            });
            (version);
            (version === __VLS_ctx.current ? ' (current)' : '');
            // @ts-ignore
            [open, selected, busy, available, current,];
        }
        if (__VLS_ctx.errorMessage) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "pyver-error" },
            });
            /** @type {__VLS_StyleScopedClasses['pyver-error']} */ ;
            (__VLS_ctx.errorMessage);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pyver-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['pyver-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(__VLS_ctx.open))
                        throw 0;
                    return (__VLS_unwrap(emit, {})[0]('close'));
                    // @ts-ignore
                    [errorMessage, errorMessage, emit,];
                } },
            ...{ class: "pyver-cancel" },
            disabled: (__VLS_ctx.busy),
        });
        /** @type {__VLS_StyleScopedClasses['pyver-cancel']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (onConfirm) },
            ...{ class: "pyver-confirm" },
            disabled: (__VLS_ctx.busy || selected.value === __VLS_ctx.current),
        });
        /** @type {__VLS_StyleScopedClasses['pyver-confirm']} */ ;
        (__VLS_ctx.busy ? 'Rebuilding…' : `Change to ${selected.value}`);
    }
    // @ts-ignore
    [selected, selected, busy, busy, busy, current,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
});
export default {};
