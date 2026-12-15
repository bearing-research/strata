/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { X } from '@lucide/vue';
import { ref, nextTick, watch, computed, onMounted } from 'vue';
import { useNotebook } from '../stores/notebook';
import { useStrata } from '../composables/useStrata';
const { defineProps, } = {};
const props = defineProps();
const { inspectReadyFor, inspectHistoryFor, evalInspect, closeInspect, cellMap, notebook } = useNotebook();
const strata = useStrata();
const inputExpr = ref('');
const historyEl = ref(null);
const ready = computed(() => inspectReadyFor(props.cellId));
const history = computed(() => inspectHistoryFor(props.cellId));
const iterations = ref([]);
const selectedIteration = ref(null);
const iterationsError = ref(null);
const iterationsLoading = ref(false);
const uriCopiedHint = ref(false);
const currentCell = computed(() => cellMap.value.get(props.cellId));
const carryVariable = computed(() => currentCell.value?.annotations?.loop?.carry ?? null);
const cellLabel = computed(() => {
    const cell = currentCell.value;
    // @name, else the short id. Not a define name: the REPL sees the cell's inputs.
    if (cell?.annotations?.name)
        return cell.annotations.name;
    return props.cellId.slice(0, 8);
});
const selectedIterationInfo = computed(() => iterations.value.find((entry) => entry.iteration === selectedIteration.value) ?? null);
async function refreshIterations() {
    if (!carryVariable.value) {
        iterations.value = [];
        selectedIteration.value = null;
        return;
    }
    const notebookId = notebook.id;
    if (!notebookId)
        return;
    iterationsLoading.value = true;
    iterationsError.value = null;
    try {
        const result = await strata.listCellIterations(notebookId, props.cellId);
        iterations.value = result.iterations;
        if (!iterations.value.length) {
            selectedIteration.value = null;
            return;
        }
        const last = iterations.value[iterations.value.length - 1].iteration;
        if (selectedIteration.value === null ||
            !iterations.value.some((entry) => entry.iteration === selectedIteration.value)) {
            selectedIteration.value = last;
        }
    }
    catch (err) {
        iterationsError.value = err instanceof Error ? err.message : String(err);
    }
    finally {
        iterationsLoading.value = false;
    }
}
onMounted(() => {
    refreshIterations();
});
// Refresh as iterations complete so the picker tracks live progress.
watch(() => currentCell.value?.loopProgress?.iteration ?? -1, () => {
    refreshIterations();
});
watch(() => props.cellId, () => {
    selectedIteration.value = null;
    refreshIterations();
});
async function copyArtifactUri() {
    const info = selectedIterationInfo.value;
    if (!info)
        return;
    try {
        await navigator.clipboard.writeText(info.artifactUri);
        uriCopiedHint.value = true;
        setTimeout(() => {
            uriCopiedHint.value = false;
        }, 1500);
    }
    catch {
        // Clipboard API can fail in insecure contexts.
    }
}
function formatBytes(n) {
    if (n < 1024)
        return `${n} B`;
    if (n < 1024 * 1024)
        return `${(n / 1024).toFixed(1)} KB`;
    return `${(n / (1024 * 1024)).toFixed(1)} MB`;
}
watch(() => history.value.length, async () => {
    await nextTick();
    if (historyEl.value) {
        historyEl.value.scrollTop = historyEl.value.scrollHeight;
    }
});
function submitExpr() {
    const expr = inputExpr.value.trim();
    if (!expr)
        return;
    evalInspect(props.cellId, expr);
    inputExpr.value = '';
}
function handleKeydown(e) {
    if (e.key === 'Enter' && !e.shiftKey) {
        e.preventDefault();
        submitExpr();
    }
}
function close() {
    closeInspect(props.cellId);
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
void {};
void {};
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    ready: {},
    carryVariable: {},
    iterationsLoading: {},
    iterationsError: {},
    iterations: {},
    selectedIterationInfo: {},
    uriCopiedHint: {},
    history: {},
    inputExpr: {},
});
const __VLS_template = () => {
    const { ready, carryVariable, iterationsLoading, iterationsError, iterations, selectedIterationInfo, uriCopiedHint, history, inputExpr } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['inspect-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-close-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-run-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['inspect-run-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['iteration-picker-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['iteration-picker-select']} */ ;
    /** @type {__VLS_StyleScopedClasses['iteration-picker-copy']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "inspect-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['inspect-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "inspect-header" },
    });
    /** @type {__VLS_StyleScopedClasses['inspect-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "inspect-title" },
    });
    /** @type {__VLS_StyleScopedClasses['inspect-title']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    (__VLS_unwrap(cellLabel, {})[0]);
    if (!ready.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "inspect-loading" },
        });
        /** @type {__VLS_StyleScopedClasses['inspect-loading']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (close) },
        ...{ class: "inspect-close-btn" },
        title: "Close inspect REPL",
        'aria-label': "Close inspect REPL",
    });
    /** @type {__VLS_StyleScopedClasses['inspect-close-btn']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof X} */
    X;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    if (carryVariable.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "iteration-picker" },
        });
        /** @type {__VLS_StyleScopedClasses['iteration-picker']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "iteration-picker-header" },
        });
        /** @type {__VLS_StyleScopedClasses['iteration-picker-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "iteration-picker-title" },
        });
        /** @type {__VLS_StyleScopedClasses['iteration-picker-title']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        (carryVariable.value);
        if (iterationsLoading.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "iteration-picker-loading" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-loading']} */ ;
        }
        if (iterationsError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "iteration-picker-error" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-error']} */ ;
            (iterationsError.value);
        }
        else if (!iterations.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "iteration-picker-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-empty']} */ ;
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "iteration-picker-row" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
                value: (__VLS_unwrap(selectedIteration, {})[0]),
                ...{ class: "iteration-picker-select" },
                title: "Select an iteration to inspect",
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-select']} */ ;
            const __VLS_5 = __VLS_tryAsConstant((iterations.value));
            for (const [entry] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                    key: (entry.iteration),
                    value: (entry.iteration),
                });
                (entry.iteration);
                (formatBytes(entry.byteSize));
                // @ts-ignore
                [cellLabel, ready, carryVariable, carryVariable, iterationsLoading, iterationsError, iterationsError, iterations, iterations, selectedIteration,];
            }
            if (selectedIterationInfo.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (copyArtifactUri) },
                    ...{ class: "iteration-picker-copy" },
                    title: (`Copy ${selectedIterationInfo.value.artifactUri}`),
                });
                /** @type {__VLS_StyleScopedClasses['iteration-picker-copy']} */ ;
                (uriCopiedHint.value ? 'copied' : 'copy URI');
            }
        }
        if (selectedIterationInfo.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "iteration-picker-meta" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-meta']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "iteration-picker-pill" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-pill']} */ ;
            (selectedIterationInfo.value.contentType);
            if (selectedIterationInfo.value.rowCount !== null) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "iteration-picker-pill" },
                });
                /** @type {__VLS_StyleScopedClasses['iteration-picker-pill']} */ ;
                (selectedIterationInfo.value.rowCount);
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({
                ...{ class: "iteration-picker-uri" },
            });
            /** @type {__VLS_StyleScopedClasses['iteration-picker-uri']} */ ;
            (selectedIterationInfo.value.artifactUri);
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "historyEl",
        ...{ class: "inspect-history" },
    });
    /** @type {__VLS_StyleScopedClasses['inspect-history']} */ ;
    if (!history.value.length && ready.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "inspect-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['inspect-hint']} */ ;
    }
    const __VLS_6 = __VLS_tryAsConstant((history.value));
    for (const [entry, i] of __VLS_vFor(__VLS_nonNull(__VLS_6))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (i),
            ...{ class: "inspect-entry" },
        });
        /** @type {__VLS_StyleScopedClasses['inspect-entry']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "inspect-expr" },
        });
        /** @type {__VLS_StyleScopedClasses['inspect-expr']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "prompt-marker" },
        });
        /** @type {__VLS_StyleScopedClasses['prompt-marker']} */ ;
        (entry.expr);
        if (entry.stdout) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "inspect-stdout" },
            });
            /** @type {__VLS_StyleScopedClasses['inspect-stdout']} */ ;
            (entry.stdout);
        }
        if (entry.error) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "inspect-error" },
            });
            /** @type {__VLS_StyleScopedClasses['inspect-error']} */ ;
            (entry.error);
        }
        else if (entry.result) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "inspect-result" },
            });
            /** @type {__VLS_StyleScopedClasses['inspect-result']} */ ;
            if (entry.type) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "inspect-type" },
                });
                /** @type {__VLS_StyleScopedClasses['inspect-type']} */ ;
                (entry.type);
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                ...{ class: "inspect-value" },
            });
            /** @type {__VLS_StyleScopedClasses['inspect-value']} */ ;
            (entry.result);
        }
        // @ts-ignore
        [ready, selectedIterationInfo, selectedIterationInfo, selectedIterationInfo, selectedIterationInfo, selectedIterationInfo, selectedIterationInfo, selectedIterationInfo, uriCopiedHint, history, history,];
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "inspect-input-row" },
    });
    /** @type {__VLS_StyleScopedClasses['inspect-input-row']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "prompt-marker" },
    });
    /** @type {__VLS_StyleScopedClasses['prompt-marker']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        ...{ onKeydown: (handleKeydown) },
        ...{ class: "inspect-input" },
        placeholder: "expression...",
        disabled: (!ready.value),
    });
    (inputExpr.value);
    /** @type {__VLS_StyleScopedClasses['inspect-input']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (submitExpr) },
        ...{ class: "inspect-run-btn" },
        disabled: (!ready.value || !inputExpr.value.trim()),
    });
    /** @type {__VLS_StyleScopedClasses['inspect-run-btn']} */ ;
    // @ts-ignore
    [ready, ready, inputExpr, inputExpr,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
