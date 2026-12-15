/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { computed } from 'vue';
import { useNotebook } from '../stores/notebook';
import { describeInput, formatBytes } from '../utils/inputWeights';
const { pendingReadConfirm, confirmReads, cancelReads, cellMap } = useNotebook();
function labelFor(cellId) {
    const cell = cellMap.value.get(cellId);
    return cell?.annotations?.name || cellId.slice(0, 8);
}
const cells = computed(() => (pendingReadConfirm.value?.cells ?? []).map((cell) => ({
    ...cell,
    label: labelFor(cell.cell_id),
    moves: formatBytes(cell.bytes_to_move),
    cost: cell.cost > 0 ? `about $${cell.cost.toFixed(2)}` : null,
    inputs: cell.inputs.map(describeInput),
})));
const message = computed(() => pendingReadConfirm.value?.message ?? null);
const messageIsLink = computed(() => /^https?:\/\/\S+$/.test(message.value ?? ''));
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
const __VLS_dotValueBindings = () => ({
    pendingReadConfirm: {},
    message: {},
    messageIsLink: {},
});
const __VLS_template = () => {
    const { pendingReadConfirm, message, messageIsLink } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['read-inputs']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-cell']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-message']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-cancel']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-confirm']} */ ;
    /** @type {__VLS_StyleScopedClasses['read-confirm']} */ ;
    if (pendingReadConfirm.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "read-overlay" },
            role: "dialog",
            'aria-modal': "true",
        });
        /** @type {__VLS_StyleScopedClasses['read-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "read-card" },
        });
        /** @type {__VLS_StyleScopedClasses['read-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "read-title" },
        });
        /** @type {__VLS_StyleScopedClasses['read-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
            ...{ class: "read-cells" },
        });
        /** @type {__VLS_StyleScopedClasses['read-cells']} */ ;
        const __VLS_0 = __VLS_tryAsConstant((__VLS_unwrap(cells, {})[0]));
        for (const [cell] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                key: (cell.cell_id),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "read-cell" },
            });
            /** @type {__VLS_StyleScopedClasses['read-cell']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (cell.label);
            (cell.moves);
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (cell.machine);
            if (cell.cost) {
                (cell.cost);
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "read-inputs" },
            });
            /** @type {__VLS_StyleScopedClasses['read-inputs']} */ ;
            const __VLS_1 = __VLS_tryAsConstant((cell.inputs));
            for (const [line] of __VLS_vFor(__VLS_nonNull(__VLS_1))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    key: (line),
                });
                (line);
                // @ts-ignore
                [pendingReadConfirm, cells,];
            }
            // @ts-ignore
            [];
        }
        if (message.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "read-message" },
            });
            /** @type {__VLS_StyleScopedClasses['read-message']} */ ;
            if (messageIsLink.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.a, __VLS_intrinsics.a)({
                    href: (message.value),
                    target: "_blank",
                    rel: "noopener noreferrer",
                });
                (message.value);
            }
            else {
                (message.value);
            }
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "read-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['read-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(cancelReads, {})[0]) },
            ...{ class: "read-cancel" },
        });
        /** @type {__VLS_StyleScopedClasses['read-cancel']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(confirmReads, {})[0]) },
            ...{ class: "read-confirm" },
        });
        /** @type {__VLS_StyleScopedClasses['read-confirm']} */ ;
    }
    // @ts-ignore
    [message, message, message, message, messageIsLink, cancelReads, confirmReads,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
