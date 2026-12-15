/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowDown, ArrowUp, Ellipsis, X } from '@lucide/vue';
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { useStrata } from '../composables/useStrata';
import { numericColumns } from '../utils/tableColumns';
const { defineProps, } = {};
const props = defineProps();
const strata = useStrata();
const PAGE_SIZES = [25, 50, 100, 250];
const OPS = [
    { v: 'contains', label: 'contains' },
    { v: 'eq', label: '=' },
    { v: 'ne', label: '≠' },
    { v: 'gt', label: '>' },
    { v: 'ge', label: '≥' },
    { v: 'lt', label: '<' },
    { v: 'le', label: '≤' },
    { v: 'between', label: 'between' },
    { v: 'is_null', label: 'is null' },
    { v: 'not_null', label: 'not null' },
];
const columns = ref(props.columns);
const rows = ref(props.previewRows);
const total = ref(props.total);
const offset = ref(0);
const pageSize = ref(50);
const sortBy = ref(null);
const sortDir = ref('asc');
const search = ref('');
const filters = ref([]);
const loading = ref(false);
const error = ref(null);
const showStats = ref(false);
const summary = ref([]);
const summaryByName = computed(() => Object.fromEntries(summary.value.map((s) => [s.name, s])));
const expanded = ref(new Set());
const showFilterForm = ref(false);
const actionsOpen = ref(false);
const draft = reactive({ col: '', op: 'contains', value: '', value2: '' });
// Without a session and artifact (e.g. mock data), only the static preview.
const canQuery = computed(() => Boolean(props.notebookId) && Boolean(props.artifactUri));
const hasQuery = computed(() => Boolean(search.value) || filters.value.length > 0);
const rangeStart = computed(() => (rows.value.length ? offset.value + 1 : 0));
const rangeEnd = computed(() => offset.value + rows.value.length);
const hasPrev = computed(() => canQuery.value && offset.value > 0);
const hasNext = computed(() => canQuery.value && offset.value + rows.value.length < total.value);
const showPager = computed(() => canQuery.value && (total.value > props.previewRows.length || hasQuery.value));
function queryOpts() {
    return {
        sortBy: sortBy.value,
        sortDir: sortDir.value,
        search: search.value || null,
        filters: filters.value,
    };
}
async function fetchPage() {
    if (!props.notebookId || !props.artifactUri)
        return;
    loading.value = true;
    error.value = null;
    try {
        const page = await strata.getCellData(props.notebookId, props.cellId, props.artifactUri, {
            offset: offset.value,
            limit: pageSize.value,
            ...queryOpts(),
        });
        if (page.pageable) {
            columns.value = page.columns;
            rows.value = page.rows;
            total.value = page.total;
            expanded.value = new Set();
        }
    }
    catch (e) {
        error.value = e.message || 'Failed to load rows';
    }
    finally {
        loading.value = false;
    }
}
/** Re-run a query from the first page (after sort / search / filter change). */
function applyQuery() {
    offset.value = 0;
    fetchPage();
}
function prevPage() {
    if (!hasPrev.value)
        return;
    offset.value = Math.max(0, offset.value - pageSize.value);
    fetchPage();
}
function nextPage() {
    if (!hasNext.value)
        return;
    offset.value = offset.value + pageSize.value;
    fetchPage();
}
function changePageSize(event) {
    pageSize.value = Number(event.target.value);
    applyQuery();
}
function sortByColumn(col) {
    if (!canQuery.value)
        return;
    if (sortBy.value !== col) {
        sortBy.value = col;
        sortDir.value = 'asc';
    }
    else if (sortDir.value === 'asc') {
        sortDir.value = 'desc';
    }
    else {
        sortBy.value = null; // third click clears the sort
    }
    applyQuery();
}
let searchTimer;
watch(search, () => {
    if (!canQuery.value)
        return;
    clearTimeout(searchTimer);
    searchTimer = setTimeout(applyQuery, 300);
});
function needsValue(op) {
    return op !== 'is_null' && op !== 'not_null';
}
function needsValue2(op) {
    return op === 'between';
}
function addFilter() {
    if (!draft.col)
        return;
    const spec = { col: draft.col, op: draft.op };
    if (needsValue(draft.op))
        spec.value = draft.value;
    if (needsValue2(draft.op))
        spec.value2 = draft.value2;
    filters.value = [...filters.value, spec];
    showFilterForm.value = false;
    draft.value = '';
    draft.value2 = '';
    applyQuery();
}
function removeFilter(index) {
    filters.value = filters.value.filter((_, i) => i !== index);
    applyQuery();
}
function filterLabel(f) {
    const op = OPS.find((o) => o.v === f.op)?.label ?? f.op;
    if (!needsValue(f.op))
        return `${f.col} ${op}`;
    if (needsValue2(f.op))
        return `${f.col} ${op} ${f.value}…${f.value2}`;
    return `${f.col} ${op} ${f.value}`;
}
async function toggleStats() {
    showStats.value = !showStats.value;
    if (showStats.value && !summary.value.length && props.notebookId) {
        try {
            summary.value = await strata.getCellDataSummary(props.notebookId, props.cellId, props.artifactUri);
        }
        catch (e) {
            error.value = e.message || 'Failed to load column stats';
        }
    }
}
function exportUrl(fmt) {
    return strata.cellDataExportUrl(props.notebookId ?? '', props.cellId, props.artifactUri, fmt, queryOpts());
}
// Cell rendering ----------------------------------------------------------
const numeric = computed(() => numericColumns(rows.value, columns.value.length));
function isNull(v) {
    return v === null || v === undefined;
}
function fmtCell(v) {
    if (isNull(v))
        return 'null';
    if (typeof v === 'number') {
        // Leave small integers (ids, years) unformatted; group larger/real numbers.
        if (Number.isInteger(v) && Math.abs(v) < 10000)
            return String(v);
        return v.toLocaleString(undefined, { maximumFractionDigits: 6 });
    }
    if (typeof v === 'object')
        return JSON.stringify(v);
    return String(v);
}
function cellKey(r, c) {
    return `${r}:${c}`;
}
function toggleCell(r, c) {
    const key = cellKey(r, c);
    const next = new Set(expanded.value);
    if (next.has(key))
        next.delete(key);
    else
        next.add(key);
    expanded.value = next;
}
// A re-run replaces the artifact; reset query state to the preview.
watch(() => props.artifactUri, () => {
    columns.value = props.columns;
    rows.value = props.previewRows;
    total.value = props.total;
    offset.value = 0;
    sortBy.value = null;
    sortDir.value = 'asc';
    search.value = '';
    filters.value = [];
    summary.value = [];
    expanded.value = new Set();
    error.value = null;
    if (canQuery.value && total.value > props.previewRows.length)
        fetchPage();
});
onMounted(() => {
    if (canQuery.value && total.value > props.previewRows.length)
        fetchPage();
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
void {};
void {};
void {};
void {};
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    canQuery: {},
    actionsOpen: {},
    showStats: {},
    showFilterForm: {},
    draft: {},
    filters: {},
    sortBy: {},
    numeric: {},
    sortDir: {},
    summaryByName: {},
    expanded: {},
    rows: {},
    columns: {},
    total: {},
    rangeStart: {},
    rangeEnd: {},
    error: {},
    loading: {},
    showPager: {},
    hasPrev: {},
    hasNext: {},
});
const __VLS_template = () => {
    const { canQuery, actionsOpen, showStats, showFilterForm, draft, filters, sortBy, numeric, sortDir, summaryByName, expanded, rows, columns, total, rangeStart, rangeEnd, error, loading, showPager, hasPrev, hasNext } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['data-table-toolbar']} */ ;
    /** @type {__VLS_StyleScopedClasses['toolbar-more']} */ ;
    /** @type {__VLS_StyleScopedClasses['toolbar-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['toolbar-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['filter-form']} */ ;
    /** @type {__VLS_StyleScopedClasses['filter-form']} */ ;
    /** @type {__VLS_StyleScopedClasses['chip-x']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['numeric']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['stats-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['stats-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['stats-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['data-table-footer']} */ ;
    /** @type {__VLS_StyleScopedClasses['range']} */ ;
    /** @type {__VLS_StyleScopedClasses['pager']} */ ;
    /** @type {__VLS_StyleScopedClasses['pager']} */ ;
    /** @type {__VLS_StyleScopedClasses['pager']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "data-table" },
        ...{ class: ({ loading: loading.value }) },
    });
    /** @type {__VLS_StyleScopedClasses['data-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['loading']} */ ;
    if (canQuery.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "data-table-toolbar" },
        });
        /** @type {__VLS_StyleScopedClasses['data-table-toolbar']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            ...{ class: "search-input" },
            type: "search",
            placeholder: "Search all columns…",
        });
        (__VLS_unwrap(search, {})[0]);
        /** @type {__VLS_StyleScopedClasses['search-input']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(canQuery.value))
                        throw 0;
                    return (actionsOpen.value = !actionsOpen.value);
                    // @ts-ignore
                    [loading, canQuery, search, actionsOpen, actionsOpen,];
                } },
            type: "button",
            ...{ class: "tool-btn toolbar-more" },
            ...{ class: ({ on: showStats.value || actionsOpen.value }) },
            'aria-label': "Table actions",
            title: "Table actions",
            'aria-expanded': (actionsOpen.value),
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['toolbar-more']} */ ;
        /** @type {__VLS_StyleScopedClasses['on']} */ ;
        let __VLS_0;
        /** @ts-ignore @type { | typeof Ellipsis} */
        Ellipsis;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(canQuery.value))
                        throw 0;
                    return (actionsOpen.value = false);
                    // @ts-ignore
                    [actionsOpen, actionsOpen, actionsOpen, showStats,];
                } },
            ...{ class: "toolbar-actions" },
            ...{ class: ({ open: actionsOpen.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['toolbar-actions']} */ ;
        /** @type {__VLS_StyleScopedClasses['open']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (toggleStats) },
            ...{ class: "tool-btn" },
            ...{ class: ({ on: showStats.value }) },
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
        /** @type {__VLS_StyleScopedClasses['on']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(canQuery.value))
                        throw 0;
                    return (showFilterForm.value = !showFilterForm.value);
                    // @ts-ignore
                    [actionsOpen, showStats, showFilterForm, showFilterForm,];
                } },
            ...{ class: "tool-btn" },
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.a, __VLS_intrinsics.a)({
            ...{ class: "tool-btn" },
            href: (exportUrl('csv')),
            download: true,
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.a, __VLS_intrinsics.a)({
            ...{ class: "tool-btn" },
            href: (exportUrl('parquet')),
            download: true,
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
    }
    if (showFilterForm.value && canQuery.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "filter-form" },
        });
        /** @type {__VLS_StyleScopedClasses['filter-form']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (draft.value.col),
        });
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            value: "",
            disabled: true,
        });
        const __VLS_5 = __VLS_tryAsConstant((columns.value));
        for (const [col] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (col),
                value: (col),
            });
            (col);
            // @ts-ignore
            [canQuery, showFilterForm, draft, columns,];
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (draft.value.op),
        });
        const __VLS_6 = __VLS_tryAsConstant((__VLS_unwrap(OPS, {})[0]));
        for (const [op] of __VLS_vFor(__VLS_nonNull(__VLS_6))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (op.v),
                value: (op.v),
            });
            (op.label);
            // @ts-ignore
            [draft, OPS,];
        }
        if (needsValue(draft.value.op)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                placeholder: "value",
            });
            (draft.value.value);
        }
        if (needsValue2(draft.value.op)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                placeholder: "and…",
            });
            (draft.value.value2);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addFilter) },
            ...{ class: "tool-btn" },
            disabled: (!draft.value.col),
        });
        /** @type {__VLS_StyleScopedClasses['tool-btn']} */ ;
    }
    if (filters.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "filter-chips" },
        });
        /** @type {__VLS_StyleScopedClasses['filter-chips']} */ ;
        const __VLS_7 = __VLS_tryAsConstant((filters.value));
        for (const [f, i] of __VLS_vFor(__VLS_nonNull(__VLS_7))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                key: (i),
                ...{ class: "chip" },
            });
            /** @type {__VLS_StyleScopedClasses['chip']} */ ;
            (filterLabel(f));
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(filters.value.length))
                            throw 0;
                        return (removeFilter(i));
                        // @ts-ignore
                        [draft, draft, draft, draft, draft, filters, filters,];
                    } },
                ...{ class: "chip-x" },
                'aria-label': "Remove filter",
            });
            /** @type {__VLS_StyleScopedClasses['chip-x']} */ ;
            let __VLS_8;
            /** @ts-ignore @type { | typeof X} */
            X;
            // @ts-ignore
            const __VLS_9 = __VLS_asFunctionalComponent1(__VLS_8, new {}({}));
            const __VLS_10 = __VLS_9({}, ...__VLS_functionalComponentArgsRest(__VLS_9));
            // @ts-ignore
            [];
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "data-table-scroll" },
    });
    /** @type {__VLS_StyleScopedClasses['data-table-scroll']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.table, __VLS_intrinsics.table)({});
    __VLS_asFunctionalElement1(__VLS_intrinsics.thead, __VLS_intrinsics.thead)({});
    __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({});
    const __VLS_13 = __VLS_tryAsConstant((columns.value));
    for (const [col, colIndex] of __VLS_vFor(__VLS_nonNull(__VLS_13))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (sortByColumn(col));
                    // @ts-ignore
                    [columns,];
                } },
            key: (col),
            ...{ class: ({ sortable: canQuery.value, active: sortBy.value === col, numeric: numeric.value[colIndex] }) },
        });
        /** @type {__VLS_StyleScopedClasses['sortable']} */ ;
        /** @type {__VLS_StyleScopedClasses['active']} */ ;
        /** @type {__VLS_StyleScopedClasses['numeric']} */ ;
        (col);
        if (sortBy.value === col) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "sort-caret" },
            });
            /** @type {__VLS_StyleScopedClasses['sort-caret']} */ ;
            if (sortDir.value === 'asc') {
                let __VLS_14;
                /** @ts-ignore @type { | typeof ArrowUp} */
                ArrowUp;
                // @ts-ignore
                const __VLS_15 = __VLS_asFunctionalComponent1(__VLS_14, new {}({}));
                const __VLS_16 = __VLS_15({}, ...__VLS_functionalComponentArgsRest(__VLS_15));
            }
            else {
                let __VLS_19;
                /** @ts-ignore @type { | typeof ArrowDown} */
                ArrowDown;
                // @ts-ignore
                const __VLS_20 = __VLS_asFunctionalComponent1(__VLS_19, new {}({}));
                const __VLS_21 = __VLS_20({}, ...__VLS_functionalComponentArgsRest(__VLS_20));
            }
        }
        // @ts-ignore
        [canQuery, sortBy, sortBy, numeric, sortDir,];
    }
    if (showStats.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({
            ...{ class: "stats-row" },
        });
        /** @type {__VLS_StyleScopedClasses['stats-row']} */ ;
        const __VLS_24 = __VLS_tryAsConstant((columns.value));
        for (const [col, colIndex] of __VLS_vFor(__VLS_nonNull(__VLS_24))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({
                key: (col),
                ...{ class: ({ numeric: numeric.value[colIndex] }) },
            });
            /** @type {__VLS_StyleScopedClasses['numeric']} */ ;
            if (summaryByName.value[col]) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "dtype" },
                });
                /** @type {__VLS_StyleScopedClasses['dtype']} */ ;
                (summaryByName.value[col].dtype);
                if (summaryByName.value[col].nulls) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "stat" },
                    });
                    /** @type {__VLS_StyleScopedClasses['stat']} */ ;
                    (summaryByName.value[col].nulls);
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "stat" },
                });
                /** @type {__VLS_StyleScopedClasses['stat']} */ ;
                (summaryByName.value[col].distinct);
                if (summaryByName.value[col].min !== null) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "stat range" },
                    });
                    /** @type {__VLS_StyleScopedClasses['stat']} */ ;
                    /** @type {__VLS_StyleScopedClasses['range']} */ ;
                    (fmtCell(summaryByName.value[col].min));
                    (fmtCell(summaryByName.value[col].max));
                }
            }
            // @ts-ignore
            [showStats, columns, numeric, summaryByName, summaryByName, summaryByName, summaryByName, summaryByName, summaryByName, summaryByName, summaryByName,];
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.tbody, __VLS_intrinsics.tbody)({});
    const __VLS_25 = __VLS_tryAsConstant((rows.value));
    for (const [row, rowIndex] of __VLS_vFor(__VLS_nonNull(__VLS_25))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({
            key: (rowIndex),
        });
        const __VLS_26 = __VLS_tryAsConstant((columns.value));
        for (const [col, colIndex] of __VLS_vFor(__VLS_nonNull(__VLS_26))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        return (toggleCell(rowIndex, colIndex));
                        // @ts-ignore
                        [columns, rows,];
                    } },
                key: (col),
                ...{ class: ({
                        numeric: numeric.value[colIndex],
                        'null-cell': isNull(row[colIndex]),
                        expanded: expanded.value.has(cellKey(rowIndex, colIndex)),
                    }) },
                title: (fmtCell(row[colIndex])),
            });
            /** @type {__VLS_StyleScopedClasses['numeric']} */ ;
            /** @type {__VLS_StyleScopedClasses['expanded']} */ ;
            /** @type {__VLS_StyleScopedClasses['null-cell']} */ ;
            (fmtCell(row[colIndex]));
            // @ts-ignore
            [numeric, expanded,];
        }
        // @ts-ignore
        [];
    }
    if (!rows.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
            colspan: (columns.value.length || 1),
            ...{ class: "empty" },
        });
        /** @type {__VLS_StyleScopedClasses['empty']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "data-table-footer" },
    });
    /** @type {__VLS_StyleScopedClasses['data-table-footer']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "range" },
    });
    /** @type {__VLS_StyleScopedClasses['range']} */ ;
    if (total.value) {
        (rangeStart.value.toLocaleString());
        (rangeEnd.value.toLocaleString());
        (total.value.toLocaleString());
    }
    else {
    }
    if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "data-table-error" },
        });
        /** @type {__VLS_StyleScopedClasses['data-table-error']} */ ;
        (error.value);
    }
    else if (loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "data-table-loading" },
        });
        /** @type {__VLS_StyleScopedClasses['data-table-loading']} */ ;
    }
    if (showPager.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "pager" },
        });
        /** @type {__VLS_StyleScopedClasses['pager']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            ...{ onChange: (changePageSize) },
            value: (__VLS_unwrap(pageSize, {})[0]),
        });
        const __VLS_27 = __VLS_tryAsConstant((__VLS_unwrap(PAGE_SIZES, {})[0]));
        for (const [size] of __VLS_vFor(__VLS_nonNull(__VLS_27))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (size),
                value: (size),
            });
            (size);
            // @ts-ignore
            [loading, columns, rows, total, total, rangeStart, rangeEnd, error, error, showPager, pageSize, PAGE_SIZES,];
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (prevPage) },
            disabled: (!hasPrev.value || loading.value),
        });
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (nextPage) },
            disabled: (!hasNext.value || loading.value),
        });
    }
    // @ts-ignore
    [loading, loading, hasPrev, hasNext,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
