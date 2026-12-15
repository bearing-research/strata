/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowLeft } from '@lucide/vue';
import { computed, defineAsyncComponent, nextTick, onMounted, onUnmounted, ref } from 'vue';
import { useRoute } from 'vue-router';
import { useNotebook } from '../stores/notebook';
import WidgetCell from '../components/WidgetCell.vue';
import DataTable from '../components/DataTable.vue';
import HtmlOutput from '../components/HtmlOutput.vue';
import { appCells as shownInApp } from '../utils/appCells';
import { parseArtifactRef } from '../utils/artifactRef';
import { renderMarkdownToHtml } from '../utils/markdown';
import { provenanceLine } from '../utils/provenanceLine';
const { defineProps, } = {};
const LineageModal = defineAsyncComponent(() => import('../components/LineageModal.vue'));
const props = defineProps();
const { notebook, orderedCells, openBySessionId, cleanupWebSocket, setViewerMode, openLineageAction, toasts, dismissToast, } = useNotebook();
const loading = ref(true);
const error = ref(null);
// Embed mode (`/app/:id?embed=1`): no title or Edit link, and the content
// height is posted to the host frame for sizing. Only the height travels, so a
// `*` target origin is safe.
const route = useRoute();
const isEmbed = computed(() => route.query.embed === '1');
const rootEl = ref(null);
let resizeObserver = null;
function postHeight() {
    if (!isEmbed.value || window.parent === window)
        return;
    const height = Math.ceil(rootEl.value?.scrollHeight ?? document.body.scrollHeight);
    window.parent.postMessage({ type: 'strata:embed:resize', sessionId: props.sessionId, height }, '*');
}
onMounted(async () => {
    cleanupWebSocket(); // drop any editor connection so we reconnect read-only
    setViewerMode(true);
    try {
        await openBySessionId(props.sessionId);
    }
    catch (e) {
        error.value = e.message || 'Failed to open notebook';
    }
    finally {
        loading.value = false;
    }
    if (isEmbed.value) {
        await nextTick();
        resizeObserver = new ResizeObserver(() => postHeight());
        if (rootEl.value)
            resizeObserver.observe(rootEl.value);
        postHeight();
    }
});
onUnmounted(() => {
    setViewerMode(false);
    cleanupWebSocket();
    resizeObserver?.disconnect();
});
const notebookName = computed(() => notebook.name || 'Notebook');
const appCells = computed(() => shownInApp(orderedCells.value));
function cellTitle(cell) {
    return cell.annotations?.name || '';
}
// One line per cell: its outputs are one run's, so they share how they were got.
function cellProvenance(cell) {
    return provenanceLine(cell.output?.computedAt, cell.lastGot, (epochSeconds) => new Date(epochSeconds * 1000).toLocaleString(undefined, {
        dateStyle: 'medium',
        timeStyle: 'short',
    }));
}
function lineageRef(cell) {
    return cell.output?.artifactUri ? parseArtifactRef(cell.output.artifactUri) : null;
}
function openLineage(cell) {
    const ref = lineageRef(cell);
    if (ref) {
        void openLineageAction(ref.id, ref.version, cellTitle(cell) || cell.id, props.sessionId);
    }
}
// A preview row arrives as a column-keyed dict; DataTable wants positional rows.
function outputRows(output) {
    const cols = output.columns ?? [];
    return (output.rows ?? []).map((row) => cols.map((c) => row[c]));
}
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
const __VLS_dotValueBindings = () => ({
    isEmbed: {},
    loading: {},
    error: {},
    appCells: {},
});
const __VLS_template = () => {
    const { isEmbed, loading, error, appCells } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['app-view']} */ ;
    /** @type {__VLS_StyleScopedClasses['app-provenance-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['app-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['edit-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['app-status']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    /** @type {__VLS_StyleScopedClasses['error']} */ ;
    /** @type {__VLS_StyleScopedClasses['toast']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "rootEl",
        ...{ class: "app-view" },
        ...{ class: ({ embed: isEmbed.value }) },
    });
    /** @type {__VLS_StyleScopedClasses['app-view']} */ ;
    /** @type {__VLS_StyleScopedClasses['embed']} */ ;
    if (!isEmbed.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
            ...{ class: "app-header" },
        });
        /** @type {__VLS_StyleScopedClasses['app-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h1, __VLS_intrinsics.h1)({});
        (__VLS_unwrap(notebookName, {})[0]);
        let __VLS_0;
        /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
        routerLink;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({
            // @ts-ignore
            ...{ class: "edit-link" },
            // @ts-ignore
            to: (`/notebook/${__VLS_ctx.sessionId}`),
        }));
        const __VLS_2 = __VLS_1({
            ...{ class: "edit-link" },
            to: (`/notebook/${__VLS_ctx.sessionId}`),
        }, ...__VLS_functionalComponentArgsRest(__VLS_1));
        /** @type {__VLS_StyleScopedClasses['edit-link']} */ ;
        var __VLS_3;
        const { default: __VLS_5 } = __VLS_nonNull(__VLS_3.slots);
        let __VLS_6;
        /** @ts-ignore @type { | typeof ArrowLeft} */
        ArrowLeft;
        // @ts-ignore
        const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({}));
        const __VLS_8 = __VLS_7({}, ...__VLS_functionalComponentArgsRest(__VLS_7));
        // @ts-ignore
        [isEmbed, isEmbed, notebookName, sessionId,];
    }
    if (loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "app-status" },
        });
        /** @type {__VLS_StyleScopedClasses['app-status']} */ ;
    }
    else if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "app-status error" },
        });
        /** @type {__VLS_StyleScopedClasses['app-status']} */ ;
        /** @type {__VLS_StyleScopedClasses['error']} */ ;
        (error.value);
    }
    else if (!appCells.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "app-status" },
        });
        /** @type {__VLS_StyleScopedClasses['app-status']} */ ;
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "app-body" },
        });
        /** @type {__VLS_StyleScopedClasses['app-body']} */ ;
        const __VLS_11 = __VLS_tryAsConstant((appCells.value));
        for (const [cell] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
                key: (cell.id),
                ...{ class: "app-cell" },
            });
            /** @type {__VLS_StyleScopedClasses['app-cell']} */ ;
            if (cellTitle(cell)) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.h2, __VLS_intrinsics.h2)({
                    ...{ class: "app-cell-title" },
                });
                /** @type {__VLS_StyleScopedClasses['app-cell-title']} */ ;
                (cellTitle(cell));
            }
            if (cell.language === 'widget') {
                const __VLS_12 = WidgetCell;
                // @ts-ignore
                const __VLS_13 = __VLS_asFunctionalComponent1(__VLS_12, new {}({
                    // @ts-ignore
                    cell: (cell),
                    // @ts-ignore
                    readOnly: true,
                }));
                const __VLS_14 = __VLS_13({
                    cell: (cell),
                    readOnly: true,
                }, ...__VLS_functionalComponentArgsRest(__VLS_13));
            }
            else if (cell.language === 'markdown') {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "app-markdown" },
                });
                const __VLS_17 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
                __VLS_17(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (__VLS_unwrap(renderMarkdownToHtml, {})[0](cell.source)), }, ...__VLS_directiveHookArgsRest(__VLS_17));
                /** @type {__VLS_StyleScopedClasses['app-markdown']} */ ;
            }
            else {
                if (cell.status === 'stale') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                        ...{ class: "app-stale" },
                        'data-testid': "app-stale",
                    });
                    /** @type {__VLS_StyleScopedClasses['app-stale']} */ ;
                }
                const __VLS_18 = __VLS_tryAsConstant((cell.displayOutputs || []));
                for (const [output, i] of __VLS_vFor(__VLS_nonNull(__VLS_18))) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        key: (i),
                        ...{ class: "app-output" },
                        ...{ class: ({ stale: cell.status === 'stale' }) },
                    });
                    /** @type {__VLS_StyleScopedClasses['app-output']} */ ;
                    /** @type {__VLS_StyleScopedClasses['stale']} */ ;
                    if (output.contentType === 'arrow/ipc' && output.columns?.length) {
                        const __VLS_19 = DataTable;
                        // @ts-ignore
                        const __VLS_20 = __VLS_asFunctionalComponent1(__VLS_19, new {}({
                            // @ts-ignore
                            notebookId: (__VLS_ctx.sessionId),
                            // @ts-ignore
                            cellId: (cell.id),
                            // @ts-ignore
                            artifactUri: (output.artifactUri || ''),
                            // @ts-ignore
                            columns: (output.columns),
                            // @ts-ignore
                            previewRows: (outputRows(output)),
                            // @ts-ignore
                            total: (output.rowCount ?? output.rows?.length ?? 0),
                        }));
                        const __VLS_21 = __VLS_20({
                            notebookId: (__VLS_ctx.sessionId),
                            cellId: (cell.id),
                            artifactUri: (output.artifactUri || ''),
                            columns: (output.columns),
                            previewRows: (outputRows(output)),
                            total: (output.rowCount ?? output.rows?.length ?? 0),
                        }, ...__VLS_functionalComponentArgsRest(__VLS_20));
                    }
                    else if (output.contentType === 'image/png' && output.inlineDataUrl) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.img)({
                            src: (output.inlineDataUrl),
                            alt: "output",
                            ...{ class: "app-image" },
                        });
                        /** @type {__VLS_StyleScopedClasses['app-image']} */ ;
                    }
                    else if (output.contentType === 'text/markdown' && output.markdownText) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                            ...{ class: "app-markdown" },
                        });
                        const __VLS_24 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
                        __VLS_24(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (__VLS_unwrap(renderMarkdownToHtml, {})[0](output.markdownText)), }, ...__VLS_directiveHookArgsRest(__VLS_24));
                        /** @type {__VLS_StyleScopedClasses['app-markdown']} */ ;
                    }
                    else if (output.contentType === 'text/html' && output.artifactUri) {
                        const __VLS_25 = HtmlOutput;
                        // @ts-ignore
                        const __VLS_26 = __VLS_asFunctionalComponent1(__VLS_25, new {}({
                            // @ts-ignore
                            notebookId: (__VLS_ctx.sessionId),
                            // @ts-ignore
                            cellId: (cell.id),
                            // @ts-ignore
                            artifactUri: (output.artifactUri),
                        }));
                        const __VLS_27 = __VLS_26({
                            notebookId: (__VLS_ctx.sessionId),
                            cellId: (cell.id),
                            artifactUri: (output.artifactUri),
                        }, ...__VLS_functionalComponentArgsRest(__VLS_26));
                    }
                    else if (output.scalar !== undefined) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                            ...{ class: "app-scalar" },
                        });
                        /** @type {__VLS_StyleScopedClasses['app-scalar']} */ ;
                        (output.scalar);
                    }
                    // @ts-ignore
                    [sessionId, sessionId, loading, error, error, appCells, appCells, renderMarkdownToHtml, renderMarkdownToHtml,];
                }
                if (cellProvenance(cell)) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                        ...{ class: "app-provenance" },
                        'data-testid': "app-provenance",
                    });
                    /** @type {__VLS_StyleScopedClasses['app-provenance']} */ ;
                    (cellProvenance(cell));
                    if (lineageRef(cell)) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                            ...{ onClick: (...[$event]) => {
                                    void $event;
                                    if (!!(loading.value))
                                        throw 0;
                                    if (!!(error.value))
                                        throw 0;
                                    if (!!(!appCells.value.length))
                                        throw 0;
                                    if (!!(cell.language === 'widget'))
                                        throw 0;
                                    if (!!(cell.language === 'markdown'))
                                        throw 0;
                                    return (openLineage(cell));
                                    // @ts-ignore
                                    [];
                                } },
                            type: "button",
                            ...{ class: "app-provenance-link" },
                            'data-testid': "app-lineage",
                        });
                        /** @type {__VLS_StyleScopedClasses['app-provenance-link']} */ ;
                    }
                }
            }
            // @ts-ignore
            [];
        }
    }
    let __VLS_30;
    /** @ts-ignore @type { | typeof LineageModal} */
    LineageModal;
    // @ts-ignore
    const __VLS_31 = __VLS_asFunctionalComponent1(__VLS_30, new {}({}));
    const __VLS_32 = __VLS_31({}, ...__VLS_functionalComponentArgsRest(__VLS_31));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "toast-stack" },
    });
    /** @type {__VLS_StyleScopedClasses['toast-stack']} */ ;
    const __VLS_35 = __VLS_tryAsConstant((__VLS_unwrap(toasts, {})[0]));
    for (const [t] of __VLS_vFor(__VLS_nonNull(__VLS_35))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (__VLS_unwrap(dismissToast, {})[0](t.id));
                    // @ts-ignore
                    [toasts, dismissToast,];
                } },
            key: (t.id),
            ...{ class: "toast" },
            ...{ class: (t.kind) },
        });
        /** @type {__VLS_StyleScopedClasses['toast']} */ ;
        (t.message);
        // @ts-ignore
        [];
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
