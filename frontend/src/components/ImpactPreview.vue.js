/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowDown, ArrowUp } from '@lucide/vue';
import { useNotebook } from '../stores/notebook';
const { currentImpactPreview, clearImpactPreview, executeCellWebSocket } = useNotebook();
function formatMs(ms) {
    if (ms < 1000)
        return `${ms}ms`;
    return `${(ms / 1000).toFixed(1)}s`;
}
function dismiss() {
    clearImpactPreview();
}
function runAnyway() {
    if (currentImpactPreview.value) {
        executeCellWebSocket(currentImpactPreview.value.targetCellId);
        clearImpactPreview();
    }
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
const __VLS_dotValueBindings = () => ({
    currentImpactPreview: {},
});
const __VLS_template = () => {
    const { currentImpactPreview } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['btn-primary']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof __VLS_components.Teleport | typeof __VLS_components.Teleport} */
    Teleport;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({
        // @ts-ignore
        to: "body",
    }));
    const __VLS_2 = __VLS_1({
        to: "body",
    }, ...__VLS_functionalComponentArgsRest(__VLS_1));
    var __VLS_3;
    const { default: __VLS_5 } = __VLS_nonNull(__VLS_3.slots);
    if (currentImpactPreview.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (dismiss) },
            ...{ class: "impact-overlay" },
        });
        /** @type {__VLS_StyleScopedClasses['impact-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: () => { } },
            ...{ class: "impact-dialog" },
        });
        /** @type {__VLS_StyleScopedClasses['impact-dialog']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h3, __VLS_intrinsics.h3)({
            ...{ class: "impact-title" },
        });
        /** @type {__VLS_StyleScopedClasses['impact-title']} */ ;
        if (currentImpactPreview.value.upstream.length > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "impact-section" },
            });
            /** @type {__VLS_StyleScopedClasses['impact-section']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "section-label" },
            });
            /** @type {__VLS_StyleScopedClasses['section-label']} */ ;
            let __VLS_6;
            /** @ts-ignore @type { | typeof ArrowUp} */
            ArrowUp;
            // @ts-ignore
            const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({}));
            const __VLS_8 = __VLS_7({}, ...__VLS_functionalComponentArgsRest(__VLS_7));
            (currentImpactPreview.value.upstream.length);
            (currentImpactPreview.value.upstream.length > 1 ? 's' : '');
            const __VLS_11 = __VLS_tryAsConstant((currentImpactPreview.value.upstream));
            for (const [step] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (step.cellId),
                    ...{ class: "impact-row" },
                });
                /** @type {__VLS_StyleScopedClasses['impact-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "impact-cell-name" },
                });
                /** @type {__VLS_StyleScopedClasses['impact-cell-name']} */ ;
                (step.cellName);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "impact-reason" },
                    ...{ class: (`reason-${step.reason}`) },
                });
                /** @type {__VLS_StyleScopedClasses['impact-reason']} */ ;
                (step.reason);
                if (step.estimatedMs) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "impact-est" },
                    });
                    /** @type {__VLS_StyleScopedClasses['impact-est']} */ ;
                    (formatMs(step.estimatedMs));
                }
                // @ts-ignore
                [currentImpactPreview, currentImpactPreview, currentImpactPreview, currentImpactPreview, currentImpactPreview,];
            }
        }
        if (currentImpactPreview.value.downstream.length > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "impact-section" },
            });
            /** @type {__VLS_StyleScopedClasses['impact-section']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "section-label" },
            });
            /** @type {__VLS_StyleScopedClasses['section-label']} */ ;
            let __VLS_12;
            /** @ts-ignore @type { | typeof ArrowDown} */
            ArrowDown;
            // @ts-ignore
            const __VLS_13 = __VLS_asFunctionalComponent1(__VLS_12, new {}({}));
            const __VLS_14 = __VLS_13({}, ...__VLS_functionalComponentArgsRest(__VLS_13));
            (currentImpactPreview.value.downstream.length);
            (currentImpactPreview.value.downstream.length > 1 ? 's' : '');
            const __VLS_17 = __VLS_tryAsConstant((currentImpactPreview.value.downstream));
            for (const [d] of __VLS_vFor(__VLS_nonNull(__VLS_17))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (d.cellId),
                    ...{ class: "impact-row" },
                });
                /** @type {__VLS_StyleScopedClasses['impact-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "impact-cell-name" },
                });
                /** @type {__VLS_StyleScopedClasses['impact-cell-name']} */ ;
                (d.cellName);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "impact-status-change" },
                });
                /** @type {__VLS_StyleScopedClasses['impact-status-change']} */ ;
                (d.currentStatus);
                // @ts-ignore
                [currentImpactPreview, currentImpactPreview, currentImpactPreview, currentImpactPreview,];
            }
        }
        if (currentImpactPreview.value.estimatedMs > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "impact-estimate" },
            });
            /** @type {__VLS_StyleScopedClasses['impact-estimate']} */ ;
            (formatMs(currentImpactPreview.value.estimatedMs));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "impact-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['impact-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (runAnyway) },
            ...{ class: "btn btn-primary" },
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-primary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (dismiss) },
            ...{ class: "btn btn-secondary" },
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    }
    // @ts-ignore
    [currentImpactPreview, currentImpactPreview,];
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
