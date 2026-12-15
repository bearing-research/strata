/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { computed } from 'vue';
import { useNotebook } from '../stores/notebook';
const { pendingInspectRequest, confirmInspectSwap, cancelInspectSwap, cellMap } = useNotebook();
function labelFor(cellId) {
    if (!cellId)
        return '';
    const cell = cellMap.value.get(cellId);
    if (cell?.annotations?.name)
        return cell.annotations.name;
    return cellId.slice(0, 8);
}
const evictLabel = computed(() => labelFor(pendingInspectRequest.value?.evictCellId));
const newLabel = computed(() => labelFor(pendingInspectRequest.value?.newCellId));
const __VLS_ctx = {};
let __VLS_components;
let __VLS_intrinsics;
let __VLS_directives;
void __VLS_ctx, __VLS_components, __VLS_intrinsics, __VLS_directives;
void {};
const __VLS_dotValueBindings = () => ({
    pendingInspectRequest: {},
});
const __VLS_template = () => {
    const { pendingInspectRequest } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['swap-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['swap-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['swap-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['swap-confirm']} */ ;
    /** @type {__VLS_StyleScopedClasses['swap-confirm']} */ ;
    if (pendingInspectRequest.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "swap-overlay" },
            role: "dialog",
            'aria-modal': "true",
        });
        /** @type {__VLS_StyleScopedClasses['swap-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "swap-card" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "swap-title" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "swap-body" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-body']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (__VLS_unwrap(newLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (__VLS_unwrap(evictLabel, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "swap-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(cancelInspectSwap, {})[0]) },
            ...{ class: "swap-cancel" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-cancel']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(confirmInspectSwap, {})[0]) },
            ...{ class: "swap-confirm" },
        });
        /** @type {__VLS_StyleScopedClasses['swap-confirm']} */ ;
    }
    // @ts-ignore
    [pendingInspectRequest, newLabel, evictLabel, cancelInspectSwap, confirmInspectSwap,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
