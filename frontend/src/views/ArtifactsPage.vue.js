/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowDown, ArrowUp } from '@lucide/vue';
import { computed, onMounted, ref, watch } from 'vue';
import { useRouter } from 'vue-router';
import { useStrata, } from '../composables/useStrata';
import PageHeader from '../components/PageHeader.vue';
import { apiErrorCode } from '../utils/refusal';
import { outputLabel } from '../utils/storeRows';
const { defineProps, } = {};
const props = defineProps();
// Back to wherever the user came from, falling back to the notebook or the home list.
const router = useRouter();
function goBack() {
    if (window.history.length > 1)
        router.back();
    else
        router.push(props.sessionId ? `/notebook/${props.sessionId}` : '/');
}
const strata = useStrata();
const PAGE_SIZE = 100;
const STATES = ['', 'ready', 'building', 'superseded', 'failed'];
const notebookName = ref('');
const stats = ref(null);
const rows = ref([]);
const loading = ref(false);
const error = ref(null);
// Listing versions is personal-mode only; a shared server still reports the stats.
const listUnavailable = ref(false);
const stateFilter = ref('');
const namePrefix = ref('');
const sort = ref('created_at');
const order = ref('desc');
const offset = ref(0);
function formatBytes(bytes) {
    if (bytes === null || bytes === undefined)
        return 'n/a';
    if (bytes < 1024)
        return `${bytes} B`;
    const units = ['KB', 'MB', 'GB', 'TB'];
    let value = bytes / 1024;
    let i = 0;
    while (value >= 1024 && i < units.length - 1) {
        value /= 1024;
        i += 1;
    }
    return `${value.toFixed(value >= 10 ? 0 : 1)} ${units[i]}`;
}
function formatRows(count) {
    if (count === null || count === undefined)
        return 'n/a';
    return count.toLocaleString();
}
function formatTime(ts) {
    if (ts === null || ts === undefined)
        return 'n/a';
    // created_at is epoch seconds.
    return new Date(ts * 1000).toLocaleString();
}
// Only the latest load may land: one for a store the page has left, or for an older filter,
// can finish after it.
let statsSeq = 0;
let listSeq = 0;
async function loadStats() {
    const seq = ++statsSeq;
    let next;
    try {
        next = props.sessionId
            ? await strata.getNotebookStoreStats(props.sessionId)
            : await strata.getArtifactStats();
    }
    catch {
        // Don't blank the table; the list load reports an unreachable store.
        next = null;
    }
    if (seq === statsSeq)
        stats.value = next;
}
async function loadArtifacts() {
    const seq = ++listSeq;
    loading.value = true;
    error.value = null;
    try {
        const query = {
            limit: PAGE_SIZE,
            offset: offset.value,
            state: stateFilter.value || undefined,
            namePrefix: namePrefix.value.trim() || undefined,
            sort: sort.value,
            order: order.value,
        };
        const data = props.sessionId
            ? await strata.getNotebookStoreArtifacts(props.sessionId, query)
            : await strata.getArtifacts(query);
        if (seq !== listSeq)
            return;
        rows.value = data.artifacts;
        notebookName.value = data.notebook_name ?? '';
    }
    catch (e) {
        if (seq !== listSeq)
            return;
        rows.value = [];
        if (apiErrorCode(e) === 'writes_disabled')
            listUnavailable.value = true;
        else
            error.value = e?.message || 'Failed to fetch artifacts';
    }
    finally {
        if (seq === listSeq)
            loading.value = false;
    }
}
function refresh() {
    void loadStats();
    void loadArtifacts();
}
function setSort(key) {
    if (sort.value === key) {
        order.value = order.value === 'asc' ? 'desc' : 'asc';
    }
    else {
        sort.value = key;
        order.value = 'desc';
    }
}
const sortIcon = computed(() => (order.value === 'asc' ? ArrowUp : ArrowDown));
function shortId(id) {
    return id.length > 20 ? `${id.slice(0, 17)}…` : id;
}
const canPrev = computed(() => offset.value > 0);
const canNext = computed(() => rows.value.length === PAGE_SIZE);
function prevPage() {
    if (!canPrev.value)
        return;
    offset.value = Math.max(0, offset.value - PAGE_SIZE);
}
function nextPage() {
    if (!canNext.value)
        return;
    offset.value += PAGE_SIZE;
}
// Back to page 1; the offset watcher refetches unless already there.
watch([stateFilter, namePrefix, sort, order], () => {
    if (offset.value !== 0)
        offset.value = 0;
    else
        void loadArtifacts();
});
watch(offset, () => {
    void loadArtifacts();
});
// One page serves both stores, and moving between their routes keeps it mounted: load the new
// store from its first page.
watch(() => props.sessionId, () => {
    notebookName.value = '';
    stats.value = null;
    rows.value = [];
    listUnavailable.value = false;
    offset.value = 0;
    refresh();
});
onMounted(() => {
    refresh();
});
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
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    notebookName: {},
    stats: {},
    listUnavailable: {},
    error: {},
    sort: {},
    rows: {},
    loading: {},
    canPrev: {},
    canNext: {},
});
const __VLS_template = () => {
    const { notebookName, stats, listUnavailable, error, sort, rows, loading, canPrev, canNext } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
    /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
    /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
    /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "artifacts" },
        'data-testid': "artifacts-page",
    });
    /** @type {__VLS_StyleScopedClasses['artifacts']} */ ;
    const __VLS_0 = PageHeader || PageHeader;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({
        // @ts-ignore
        ...{ 'onBack': {} },
    }));
    const __VLS_2 = __VLS_1({
        ...{ 'onBack': {} },
    }, ...__VLS_functionalComponentArgsRest(__VLS_1));
    let __VLS_5;
    const __VLS_6 = {
        /** @type {typeof __VLS_5.back} */
        onBack: (goBack),
    };
    void __VLS_6;
    var __VLS_3;
    var __VLS_4;
    const { default: __VLS_7 } = __VLS_nonNull(__VLS_3.slots);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "crumb" },
    });
    /** @type {__VLS_StyleScopedClasses['crumb']} */ ;
    if (__VLS_ctx.sessionId) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "page-name" },
            'data-testid': "artifacts-scope",
        });
        /** @type {__VLS_StyleScopedClasses['page-name']} */ ;
        (notebookName.value || 'notebook');
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "crumb" },
        });
        /** @type {__VLS_StyleScopedClasses['crumb']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "page-name" },
        });
        /** @type {__VLS_StyleScopedClasses['page-name']} */ ;
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "page-name" },
            'data-testid': "artifacts-scope",
        });
        /** @type {__VLS_StyleScopedClasses['page-name']} */ ;
    }
    {
        const { actions: __VLS_8 } = __VLS_nonNull(__VLS_3.slots);
        let __VLS_9;
        /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
        routerLink;
        // @ts-ignore
        const __VLS_10 = __VLS_asFunctionalComponent1(__VLS_9, new {}({
            // @ts-ignore
            to: "/logs",
            // @ts-ignore
            ...{ class: "nav-link" },
            // @ts-ignore
            dataTestid: "nav-logs",
        }));
        const __VLS_11 = __VLS_10({
            to: "/logs",
            ...{ class: "nav-link" },
            dataTestid: "nav-logs",
        }, ...__VLS_functionalComponentArgsRest(__VLS_10));
        /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
        var __VLS_12;
        const { default: __VLS_14 } = __VLS_nonNull(__VLS_12.slots);
        // @ts-ignore
        [sessionId, notebookName,];
        // @ts-ignore
        [];
    }
    // @ts-ignore
    [];
    __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
        ...{ class: "scope-note" },
        'data-testid': "artifacts-scope-note",
    });
    /** @type {__VLS_StyleScopedClasses['scope-note']} */ ;
    if (__VLS_ctx.sessionId) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    }
    else {
    }
    if (stats.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-strip" },
            'data-testid': "artifact-stats",
        });
        /** @type {__VLS_StyleScopedClasses['stat-strip']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (stats.value.total_versions.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (stats.value.name_count.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value ready" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        /** @type {__VLS_StyleScopedClasses['ready']} */ ;
        (stats.value.ready_versions.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value building" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        /** @type {__VLS_StyleScopedClasses['building']} */ ;
        (stats.value.building_versions.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (stats.value.superseded_versions.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value failed" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        /** @type {__VLS_StyleScopedClasses['failed']} */ ;
        (stats.value.failed_versions.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (formatBytes(stats.value.total_bytes));
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-card" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-card']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (stats.value.total_rows.toLocaleString());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
    }
    if (listUnavailable.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "banner banner-info" },
            'data-testid': "artifacts-list-unavailable",
        });
        /** @type {__VLS_StyleScopedClasses['banner']} */ ;
        /** @type {__VLS_StyleScopedClasses['banner-info']} */ ;
    }
    if (!listUnavailable.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "filter-bar" },
        });
        /** @type {__VLS_StyleScopedClasses['filter-bar']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "filter" },
        });
        /** @type {__VLS_StyleScopedClasses['filter']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (__VLS_unwrap(stateFilter, {})[0]),
            ...{ class: "control" },
            'data-testid': "artifacts-state",
        });
        /** @type {__VLS_StyleScopedClasses['control']} */ ;
        const __VLS_15 = __VLS_tryAsConstant((__VLS_unwrap(STATES, {})[0]));
        for (const [s] of __VLS_vFor(__VLS_nonNull(__VLS_15))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (s),
                value: (s),
            });
            (s ? s : 'all');
            // @ts-ignore
            [sessionId, stats, stats, stats, stats, stats, stats, stats, stats, stats, listUnavailable, listUnavailable, stateFilter, STATES,];
        }
        if (!__VLS_ctx.sessionId) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "filter filter-grow" },
            });
            /** @type {__VLS_StyleScopedClasses['filter']} */ ;
            /** @type {__VLS_StyleScopedClasses['filter-grow']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (__VLS_unwrap(namePrefix, {})[0]),
                ...{ class: "control" },
                type: "text",
                placeholder: "filter by name prefix",
                'data-testid': "artifacts-name-prefix",
            });
            /** @type {__VLS_StyleScopedClasses['control']} */ ;
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (refresh) },
            ...{ class: "btn" },
            disabled: (loading.value),
            'data-testid': "artifacts-refresh",
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    }
    if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "banner banner-error" },
            'data-testid': "artifacts-error",
        });
        /** @type {__VLS_StyleScopedClasses['banner']} */ ;
        /** @type {__VLS_StyleScopedClasses['banner-error']} */ ;
        (error.value);
    }
    if (!listUnavailable.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "table-wrap" },
        });
        /** @type {__VLS_StyleScopedClasses['table-wrap']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.table, __VLS_intrinsics.table)({
            ...{ class: "artifact-table" },
            'data-testid': "artifacts-table",
        });
        /** @type {__VLS_StyleScopedClasses['artifact-table']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.thead, __VLS_intrinsics.thead)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({});
        if (__VLS_ctx.sessionId) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        }
        else {
            __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(!listUnavailable.value))
                        throw 0;
                    return (setSort('row_count'));
                    // @ts-ignore
                    [sessionId, sessionId, listUnavailable, namePrefix, loading, error, error,];
                } },
            ...{ class: "sortable num" },
        });
        /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
        /** @type {__VLS_StyleScopedClasses['num']} */ ;
        if (sort.value === 'row_count') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "sort-ind" },
            });
            /** @type {__VLS_StyleScopedClasses['sort-ind']} */ ;
            const __VLS_16 = (__VLS_unwrap(sortIcon, {})[0]);
            // @ts-ignore
            const __VLS_17 = __VLS_asFunctionalComponent1(__VLS_16, new {}({}));
            const __VLS_18 = __VLS_17({}, ...__VLS_functionalComponentArgsRest(__VLS_17));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(!listUnavailable.value))
                        throw 0;
                    return (setSort('byte_size'));
                    // @ts-ignore
                    [sort, sortIcon,];
                } },
            ...{ class: "sortable num" },
        });
        /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
        /** @type {__VLS_StyleScopedClasses['num']} */ ;
        if (sort.value === 'byte_size') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "sort-ind" },
            });
            /** @type {__VLS_StyleScopedClasses['sort-ind']} */ ;
            const __VLS_21 = (__VLS_unwrap(sortIcon, {})[0]);
            // @ts-ignore
            const __VLS_22 = __VLS_asFunctionalComponent1(__VLS_21, new {}({}));
            const __VLS_23 = __VLS_22({}, ...__VLS_functionalComponentArgsRest(__VLS_22));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(!listUnavailable.value))
                        throw 0;
                    return (setSort('created_at'));
                    // @ts-ignore
                    [sort, sortIcon,];
                } },
            ...{ class: "sortable" },
        });
        /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
        if (sort.value === 'created_at') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "sort-ind" },
            });
            /** @type {__VLS_StyleScopedClasses['sort-ind']} */ ;
            const __VLS_26 = (__VLS_unwrap(sortIcon, {})[0]);
            // @ts-ignore
            const __VLS_27 = __VLS_asFunctionalComponent1(__VLS_26, new {}({}));
            const __VLS_28 = __VLS_27({}, ...__VLS_functionalComponentArgsRest(__VLS_27));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.tbody, __VLS_intrinsics.tbody)({});
        if (!rows.value.length && !loading.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                colspan: (__VLS_ctx.sessionId ? 7 : 6),
                ...{ class: "empty" },
            });
            /** @type {__VLS_StyleScopedClasses['empty']} */ ;
        }
        const __VLS_31 = __VLS_tryAsConstant((rows.value));
        for (const [a] of __VLS_vFor(__VLS_nonNull(__VLS_31))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({
                key: (a.artifact_uri),
                'data-testid': (`artifact-row-${a.artifact_id}-${a.version}`),
            });
            if (__VLS_ctx.sessionId) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                    ...{ class: "mono" },
                    title: (a.cell_id ?? undefined),
                });
                /** @type {__VLS_StyleScopedClasses['mono']} */ ;
                (a.cell_name || a.cell_id || 'n/a');
                __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                    ...{ class: "mono" },
                    title: (a.artifact_id),
                });
                /** @type {__VLS_StyleScopedClasses['mono']} */ ;
                (__VLS_unwrap(outputLabel, {})[0](a.output, a.artifact_id));
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                    ...{ class: "mono" },
                    title: (a.artifact_id),
                });
                /** @type {__VLS_StyleScopedClasses['mono']} */ ;
                (shortId(a.artifact_id));
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "num" },
            });
            /** @type {__VLS_StyleScopedClasses['num']} */ ;
            (a.version);
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "state-pill" },
                ...{ class: (`state-${a.state}`) },
            });
            /** @type {__VLS_StyleScopedClasses['state-pill']} */ ;
            (a.state);
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "num" },
            });
            /** @type {__VLS_StyleScopedClasses['num']} */ ;
            (formatRows(a.row_count));
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "num" },
            });
            /** @type {__VLS_StyleScopedClasses['num']} */ ;
            (formatBytes(a.byte_size));
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({});
            (formatTime(a.created_at));
            // @ts-ignore
            [sessionId, sessionId, loading, sort, sortIcon, rows, rows, outputLabel,];
        }
    }
    if (!listUnavailable.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "pager" },
        });
        /** @type {__VLS_StyleScopedClasses['pager']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (prevPage) },
            ...{ class: "btn btn-secondary" },
            disabled: (!canPrev.value),
            'data-testid': "artifacts-prev",
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "page-info" },
        });
        /** @type {__VLS_StyleScopedClasses['page-info']} */ ;
        (__VLS_unwrap(offset, {})[0] + 1);
        (__VLS_unwrap(offset, {})[0] + rows.value.length);
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (nextPage) },
            ...{ class: "btn btn-secondary" },
            disabled: (!canNext.value),
            'data-testid': "artifacts-next",
        });
        /** @type {__VLS_StyleScopedClasses['btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    }
    // @ts-ignore
    [listUnavailable, rows, canPrev, offset, offset, canNext,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
