/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { GitBranch, RefreshCw, X } from '@lucide/vue';
import { computed, onMounted, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { branchOrigin, checkpointContents, } from '../utils/checkpoints';
import { formatBytes } from '../utils/inputWeights';
const { defineProps, defineEmits, } = {};
const props = defineProps();
const emit = defineEmits();
const { cellMap, connected, environmentMutationActive, executeCellWebSocket, listCellCheckpoints } = useNotebook();
const runs = ref([]);
const loading = ref(false);
const error = ref(null);
const cell = computed(() => cellMap.value.get(props.cellId));
const running = computed(() => cell.value?.status === 'running');
const canBranch = computed(() => connected.value && !environmentMutationActive.value && !running.value);
const cellLabel = computed(() => cell.value?.annotations?.name || props.cellId.slice(0, 8));
// A run's start and its end each refresh, and the earlier answer can land last.
let latestRefresh = 0;
async function refresh() {
    const mine = ++latestRefresh;
    loading.value = true;
    try {
        const listed = await listCellCheckpoints(props.cellId);
        if (mine !== latestRefresh)
            return;
        runs.value = listed;
        error.value = null;
    }
    catch (err) {
        if (mine !== latestRefresh)
            return;
        error.value = err instanceof Error ? err.message : String(err);
    }
    finally {
        if (mine === latestRefresh)
            loading.value = false;
    }
}
onMounted(refresh);
// A run that starts or settles changes what is stored; checkpoints saved meanwhile
// arrive with Refresh.
watch(() => cell.value?.status, refresh);
function branch(checkpoint) {
    if (canBranch.value)
        executeCellWebSocket(props.cellId, checkpoint.releaseId);
}
function formatTime(seconds) {
    return new Date(seconds * 1000).toLocaleString(undefined, {
        month: 'short',
        day: 'numeric',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
    });
}
const STATUS_TITLES = {
    running: 'This run is still going',
    interrupted: 'This run stopped before it finished. Run continues it from its latest checkpoint while the cell and its inputs are unchanged.',
    finished: 'This run finished and stored its outputs',
    failed: 'This run was ended without finishing',
};
function originLabel(run) {
    if (run.init === null)
        return '';
    const origin = branchOrigin(run, runs.value);
    if (!origin)
        return 'branch';
    const from = origin.run.startedAt === null ? '' : ` of the ${formatTime(origin.run.startedAt)} run`;
    return `branch from #${origin.checkpoint.sequence}${from}`;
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
void {};
void {};
void {};
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    loading: {},
    error: {},
    runs: {},
    STATUS_TITLES: {},
    canBranch: {},
});
const __VLS_template = () => {
    const { loading, error, runs, STATUS_TITLES, canBranch } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['checkpoints-panel']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-icon-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-branch-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-branch-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-branch-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "checkpoints-panel" },
        'data-testid': "checkpoints-panel",
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "checkpoints-header" },
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "checkpoints-title" },
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-title']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    (__VLS_unwrap(cellLabel, {})[0]);
    if (loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "checkpoints-loading" },
        });
        /** @type {__VLS_StyleScopedClasses['checkpoints-loading']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (refresh) },
        ...{ class: "checkpoints-icon-btn checkpoints-refresh" },
        title: "Refresh",
        'aria-label': "Refresh checkpoints",
        disabled: (loading.value),
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-icon-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-refresh']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof RefreshCw} */
    RefreshCw;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(emit, {})[0]('close'));
                // @ts-ignore
                [cellLabel, loading, loading, emit,];
            } },
        ...{ class: "checkpoints-icon-btn checkpoints-close" },
        title: "Close checkpoints panel",
        'aria-label': "Close checkpoints panel",
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-icon-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['checkpoints-close']} */ ;
    let __VLS_5;
    /** @ts-ignore @type { | typeof X} */
    X;
    // @ts-ignore
    const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
    const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "checkpoints-body" },
    });
    /** @type {__VLS_StyleScopedClasses['checkpoints-body']} */ ;
    if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "checkpoints-error" },
        });
        /** @type {__VLS_StyleScopedClasses['checkpoints-error']} */ ;
        (error.value);
    }
    else if (!runs.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "checkpoints-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['checkpoints-empty']} */ ;
        if (!loading.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        }
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "checkpoints-hint" },
        });
        /** @type {__VLS_StyleScopedClasses['checkpoints-hint']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        const __VLS_10 = __VLS_tryAsConstant((runs.value));
        for (const [run] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
                key: (run.buildId),
                ...{ class: "checkpoints-run" },
                'data-testid': "checkpoints-run",
            });
            /** @type {__VLS_StyleScopedClasses['checkpoints-run']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "checkpoints-run-head" },
            });
            /** @type {__VLS_StyleScopedClasses['checkpoints-run-head']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "checkpoints-run-title" },
            });
            /** @type {__VLS_StyleScopedClasses['checkpoints-run-title']} */ ;
            if (run.startedAt !== null) {
                (formatTime(run.startedAt));
            }
            if (run.variant) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-chip" },
                    title: "Variant",
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-chip']} */ ;
                (run.variant);
            }
            if (run.status) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-status" },
                    ...{ class: (`checkpoints-status--${run.status}`) },
                    title: (STATUS_TITLES.value[run.status]),
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-status']} */ ;
                (run.status);
            }
            if (run.init !== null) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-origin" },
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-origin']} */ ;
                (originLabel(run));
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                ...{ class: "checkpoints-list" },
            });
            /** @type {__VLS_StyleScopedClasses['checkpoints-list']} */ ;
            const __VLS_11 = __VLS_tryAsConstant((run.checkpoints));
            for (const [checkpoint] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                    key: (checkpoint.releaseId),
                    ...{ class: "checkpoints-row" },
                    'data-testid': "checkpoint-row",
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-seq" },
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-seq']} */ ;
                (checkpoint.sequence);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-time" },
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-time']} */ ;
                (formatTime(checkpoint.createdAt));
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-contents" },
                    title: (__VLS_unwrap(checkpointContents, {})[0](checkpoint)),
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-contents']} */ ;
                (__VLS_unwrap(checkpointContents, {})[0](checkpoint));
                if (checkpoint.step !== null) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "checkpoints-chip" },
                    });
                    /** @type {__VLS_StyleScopedClasses['checkpoints-chip']} */ ;
                    (checkpoint.step);
                }
                const __VLS_12 = __VLS_tryAsConstant((checkpoint.heads));
                for (const [head] of __VLS_vFor(__VLS_nonNull(__VLS_12))) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        key: (head),
                        ...{ class: "checkpoints-chip checkpoints-chip--head" },
                        title: "A head points at this checkpoint, so prune keeps it",
                    });
                    /** @type {__VLS_StyleScopedClasses['checkpoints-chip']} */ ;
                    /** @type {__VLS_StyleScopedClasses['checkpoints-chip--head']} */ ;
                    (head);
                    // @ts-ignore
                    [loading, error, error, runs, runs, STATUS_TITLES, checkpointContents, checkpointContents,];
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "checkpoints-size" },
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-size']} */ ;
                (__VLS_unwrap(formatBytes, {})[0](checkpoint.byteSize));
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(error.value))
                                throw 0;
                            if (!!(!runs.value.length))
                                throw 0;
                            return (branch(checkpoint));
                            // @ts-ignore
                            [formatBytes,];
                        } },
                    ...{ class: "checkpoints-branch-btn" },
                    title: "Run this cell from this checkpoint",
                    'data-testid': "checkpoint-branch-button",
                    disabled: (!canBranch.value),
                });
                /** @type {__VLS_StyleScopedClasses['checkpoints-branch-btn']} */ ;
                let __VLS_13;
                /** @ts-ignore @type { | typeof GitBranch} */
                GitBranch;
                // @ts-ignore
                const __VLS_14 = __VLS_asFunctionalComponent1(__VLS_13, new {}({}));
                const __VLS_15 = __VLS_14({}, ...__VLS_functionalComponentArgsRest(__VLS_14));
                // @ts-ignore
                [canBranch,];
            }
            // @ts-ignore
            [];
        }
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
});
export default {};
