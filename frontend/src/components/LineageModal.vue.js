/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Database, Hexagon, X } from '@lucide/vue';
import { onBeforeUnmount, onMounted } from 'vue';
import { useNotebook } from '../stores/notebook';
const { lineageOpen, lineageTitle, lineageRows, lineageLoading, lineageError, closeLineage } = useNotebook();
function onKeydown(event) {
    if (lineageOpen.value && event.key === 'Escape')
        closeLineage();
}
onMounted(() => document.addEventListener('keydown', onKeydown));
// The open flag lives in the store; leaving the page must not leave the overlay up.
onBeforeUnmount(() => {
    document.removeEventListener('keydown', onKeydown);
    closeLineage();
});
function formatMs(ms) {
    if (ms < 1000)
        return `${Math.round(ms)}ms`;
    if (ms < 60_000)
        return `${(ms / 1000).toFixed(1)}s`;
    return `${Math.round(ms / 60_000)}m`;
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
const __VLS_dotValueBindings = () => ({
    lineageOpen: {},
    lineageLoading: {},
    lineageError: {},
    lineageRows: {},
});
const __VLS_template = () => {
    const { lineageOpen, lineageLoading, lineageError, lineageRows } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['ltype']} */ ;
    if (lineageOpen.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (__VLS_unwrap(closeLineage, {})[0]) },
            ...{ class: "lineage-overlay" },
        });
        /** @type {__VLS_StyleScopedClasses['lineage-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "lineage-modal" },
            role: "dialog",
            'aria-modal': "true",
        });
        /** @type {__VLS_StyleScopedClasses['lineage-modal']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
            ...{ class: "lineage-header" },
        });
        /** @type {__VLS_StyleScopedClasses['lineage-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "lineage-title" },
        });
        /** @type {__VLS_StyleScopedClasses['lineage-title']} */ ;
        (__VLS_unwrap(lineageTitle, {})[0]);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (__VLS_unwrap(closeLineage, {})[0]) },
            ...{ class: "lineage-close" },
            'aria-label': "Close",
        });
        /** @type {__VLS_StyleScopedClasses['lineage-close']} */ ;
        let __VLS_0;
        /** @ts-ignore @type { | typeof X} */
        X;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "lineage-body" },
        });
        /** @type {__VLS_StyleScopedClasses['lineage-body']} */ ;
        if (lineageLoading.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "lineage-muted" },
            });
            /** @type {__VLS_StyleScopedClasses['lineage-muted']} */ ;
        }
        else if (lineageError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "lineage-error" },
            });
            /** @type {__VLS_StyleScopedClasses['lineage-error']} */ ;
            (lineageError.value);
        }
        else if (!lineageRows.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "lineage-muted" },
            });
            /** @type {__VLS_StyleScopedClasses['lineage-muted']} */ ;
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "lineage-tree" },
            });
            /** @type {__VLS_StyleScopedClasses['lineage-tree']} */ ;
            const __VLS_5 = __VLS_tryAsConstant((lineageRows.value));
            for (const [row, i] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (`${row.uri}:${i}`),
                    ...{ class: "lineage-row" },
                    ...{ style: ({ paddingLeft: row.depth * 18 + 'px' }) },
                });
                /** @type {__VLS_StyleScopedClasses['lineage-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "branch" },
                });
                /** @type {__VLS_StyleScopedClasses['branch']} */ ;
                (row.depth === 0 ? '' : '└─');
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "ltype" },
                    ...{ class: (row.type) },
                });
                /** @type {__VLS_StyleScopedClasses['ltype']} */ ;
                if (row.type === 'table') {
                    let __VLS_6;
                    /** @ts-ignore @type { | typeof Database} */
                    Database;
                    // @ts-ignore
                    const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({}));
                    const __VLS_8 = __VLS_7({}, ...__VLS_functionalComponentArgsRest(__VLS_7));
                }
                else {
                    let __VLS_11;
                    /** @ts-ignore @type { | typeof Hexagon} */
                    Hexagon;
                    // @ts-ignore
                    const __VLS_12 = __VLS_asFunctionalComponent1(__VLS_11, new {}({}));
                    const __VLS_13 = __VLS_12({}, ...__VLS_functionalComponentArgsRest(__VLS_12));
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "llabel" },
                });
                /** @type {__VLS_StyleScopedClasses['llabel']} */ ;
                (row.label);
                if (row.version != null) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "lver" },
                    });
                    /** @type {__VLS_StyleScopedClasses['lver']} */ ;
                    (row.version);
                }
                if (row.principal) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "lmeta lwho" },
                    });
                    /** @type {__VLS_StyleScopedClasses['lmeta']} */ ;
                    /** @type {__VLS_StyleScopedClasses['lwho']} */ ;
                    (row.principal);
                }
                if (row.buildEnv) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "lmeta lenv" },
                    });
                    /** @type {__VLS_StyleScopedClasses['lmeta']} */ ;
                    /** @type {__VLS_StyleScopedClasses['lenv']} */ ;
                    (row.buildEnv);
                }
                if (row.buildDurationMs > 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "lmeta lcost" },
                    });
                    /** @type {__VLS_StyleScopedClasses['lmeta']} */ ;
                    /** @type {__VLS_StyleScopedClasses['lcost']} */ ;
                    (formatMs(row.buildDurationMs));
                }
                if (row.envHash) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "lmeta lenvhash" },
                        title: (row.envHash),
                    });
                    /** @type {__VLS_StyleScopedClasses['lmeta']} */ ;
                    /** @type {__VLS_StyleScopedClasses['lenvhash']} */ ;
                    (row.envHash.slice(0, 8));
                }
                // @ts-ignore
                [lineageOpen, closeLineage, closeLineage, lineageTitle, lineageLoading, lineageError, lineageError, lineageRows, lineageRows,];
            }
        }
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
