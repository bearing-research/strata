/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Circle } from '@lucide/vue';
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue';
import { useRouter } from 'vue-router';
import { useStrata } from '../composables/useStrata';
import PageHeader from '../components/PageHeader.vue';
// Back to wherever the user came from, falling back to the home list.
const router = useRouter();
function goBack() {
    if (window.history.length > 1)
        router.back();
    else
        router.push('/');
}
const strata = useStrata();
const LEVELS = ['', 'debug', 'info', 'warning', 'error'];
const MAX_ENTRIES = 2000;
const POLL_INTERVAL_MS = 1000;
const FETCH_LIMIT = 500;
// Known fields rendered in the row itself; everything else is structured
// context shown in the expandable detail row.
const KNOWN_FIELDS = new Set(['cursor', 'timestamp', 'level', 'logger', 'message', 'notebook_id']);
const level = ref('');
const notebook = ref('');
const regex = ref('');
const regexError = ref(null);
const liveTail = ref(false);
const loading = ref(false);
const error = ref(null);
const entries = ref([]);
const cursor = ref(0);
const expanded = ref(new Set());
const listEl = ref(null);
// Scrolling up stops auto-follow so incoming lines don't yank the view.
const stickToBottom = ref(true);
let pollTimer = null;
function validateRegex() {
    regexError.value = null;
    if (!regex.value)
        return true;
    try {
        // eslint-disable-next-line no-new
        new RegExp(regex.value);
        return true;
    }
    catch (e) {
        regexError.value = e?.message || 'Invalid regular expression';
        return false;
    }
}
function currentQuery(since) {
    return {
        since,
        level: level.value || undefined,
        notebook: notebook.value.trim() || undefined,
        regex: regex.value || undefined,
        limit: FETCH_LIMIT,
    };
}
function extraFields(entry) {
    return Object.entries(entry).filter(([k]) => !KNOWN_FIELDS.has(k));
}
async function scrollToBottom() {
    await nextTick();
    const el = listEl.value;
    if (el)
        el.scrollTop = el.scrollHeight;
}
function onScroll() {
    const el = listEl.value;
    if (!el)
        return;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    stickToBottom.value = atBottom;
}
// Reset the buffer and fetch from the start.
async function reload() {
    if (!validateRegex())
        return;
    loading.value = true;
    error.value = null;
    try {
        const data = await strata.getLogs(currentQuery(0));
        entries.value = data.entries;
        cursor.value = data.cursor;
        expanded.value = new Set();
        await scrollToBottom();
        stickToBottom.value = true;
    }
    catch (e) {
        error.value = e?.message || 'Failed to fetch logs';
    }
    finally {
        loading.value = false;
    }
}
async function poll() {
    if (regexError.value)
        return;
    try {
        const data = await strata.getLogs(currentQuery(cursor.value));
        if (data.entries.length) {
            entries.value = [...entries.value, ...data.entries].slice(-MAX_ENTRIES);
            if (stickToBottom.value)
                await scrollToBottom();
        }
        cursor.value = data.cursor;
        error.value = null;
    }
    catch (e) {
        error.value = e?.message || 'Failed to tail logs';
    }
}
function startPolling() {
    stopPolling();
    pollTimer = setInterval(() => void poll(), POLL_INTERVAL_MS);
}
function stopPolling() {
    if (pollTimer) {
        clearInterval(pollTimer);
        pollTimer = null;
    }
}
function toggleExpanded(c) {
    const next = new Set(expanded.value);
    if (next.has(c))
        next.delete(c);
    else
        next.add(c);
    expanded.value = next;
}
function clearFilters() {
    level.value = '';
    notebook.value = '';
    regex.value = '';
    regexError.value = null;
}
const hasEntries = computed(() => entries.value.length > 0);
watch(liveTail, (on) => {
    if (on)
        startPolling();
    else
        stopPolling();
});
watch([level, notebook, regex], () => {
    void reload();
});
onMounted(() => {
    void reload();
});
onBeforeUnmount(() => {
    stopPolling();
});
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
void {};
void {};
void {};
const __VLS_dotValueBindings = () => ({
    regexError: {},
    error: {},
    hasEntries: {},
    loading: {},
    expanded: {},
    entries: {},
    liveTail: {},
});
const __VLS_template = () => {
    const { regexError, error, hasEntries, loading, expanded, entries, liveTail } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['control']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['log-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
    /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
    /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
    /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
    /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "logs" },
        'data-testid': "logs-page",
    });
    /** @type {__VLS_StyleScopedClasses['logs']} */ ;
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
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "page-name" },
    });
    /** @type {__VLS_StyleScopedClasses['page-name']} */ ;
    {
        const { actions: __VLS_8 } = __VLS_nonNull(__VLS_3.slots);
        let __VLS_9;
        /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
        routerLink;
        // @ts-ignore
        const __VLS_10 = __VLS_asFunctionalComponent1(__VLS_9, new {}({
            // @ts-ignore
            to: "/artifacts",
            // @ts-ignore
            ...{ class: "nav-link" },
            // @ts-ignore
            dataTestid: "nav-artifacts",
        }));
        const __VLS_11 = __VLS_10({
            to: "/artifacts",
            ...{ class: "nav-link" },
            dataTestid: "nav-artifacts",
        }, ...__VLS_functionalComponentArgsRest(__VLS_10));
        /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
        var __VLS_12;
        const { default: __VLS_14 } = __VLS_nonNull(__VLS_12.slots);
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "filter-bar" },
    });
    /** @type {__VLS_StyleScopedClasses['filter-bar']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
        ...{ class: "filter" },
    });
    /** @type {__VLS_StyleScopedClasses['filter']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
        value: (__VLS_unwrap(level, {})[0]),
        ...{ class: "control" },
        'data-testid': "logs-level",
    });
    /** @type {__VLS_StyleScopedClasses['control']} */ ;
    const __VLS_15 = __VLS_tryAsConstant((__VLS_unwrap(LEVELS, {})[0]));
    for (const [lvl] of __VLS_vFor(__VLS_nonNull(__VLS_15))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            key: (lvl),
            value: (lvl),
        });
        (lvl ? lvl.toUpperCase() : 'ALL');
        // @ts-ignore
        [level, LEVELS,];
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
        ...{ class: "filter" },
    });
    /** @type {__VLS_StyleScopedClasses['filter']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        value: (__VLS_unwrap(notebook, {})[0]),
        ...{ class: "control" },
        type: "text",
        placeholder: "notebook id",
        'data-testid': "logs-notebook",
    });
    /** @type {__VLS_StyleScopedClasses['control']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
        ...{ class: "filter filter-grow" },
    });
    /** @type {__VLS_StyleScopedClasses['filter']} */ ;
    /** @type {__VLS_StyleScopedClasses['filter-grow']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        value: (__VLS_unwrap(regex, {})[0]),
        ...{ class: "control" },
        ...{ class: ({ invalid: regexError.value }) },
        type: "text",
        placeholder: "e.g. cache|error",
        'data-testid': "logs-regex",
    });
    /** @type {__VLS_StyleScopedClasses['control']} */ ;
    /** @type {__VLS_StyleScopedClasses['invalid']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
        ...{ class: "filter tail-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['filter']} */ ;
    /** @type {__VLS_StyleScopedClasses['tail-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
        type: "checkbox",
        'data-testid': "logs-tail",
    });
    (liveTail.value);
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (reload) },
        ...{ class: "btn" },
        disabled: (loading.value),
        'data-testid': "logs-refresh",
    });
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (clearFilters) },
        ...{ class: "btn btn-secondary" },
    });
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    if (regexError.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "banner banner-error" },
            'data-testid': "logs-regex-error",
        });
        /** @type {__VLS_StyleScopedClasses['banner']} */ ;
        /** @type {__VLS_StyleScopedClasses['banner-error']} */ ;
        (regexError.value);
    }
    else if (error.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "banner banner-error" },
        });
        /** @type {__VLS_StyleScopedClasses['banner']} */ ;
        /** @type {__VLS_StyleScopedClasses['banner-error']} */ ;
        (error.value);
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onScroll: (onScroll) },
        ref: "listEl",
        ...{ class: "log-list" },
        'data-testid': "logs-list",
    });
    /** @type {__VLS_StyleScopedClasses['log-list']} */ ;
    if (!hasEntries.value && !loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "empty" },
        });
        /** @type {__VLS_StyleScopedClasses['empty']} */ ;
    }
    const __VLS_16 = __VLS_tryAsConstant((entries.value));
    for (const [entry] of __VLS_vFor(__VLS_nonNull(__VLS_16))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (toggleExpanded(entry.cursor));
                    // @ts-ignore
                    [notebook, regex, regexError, regexError, regexError, liveTail, loading, loading, error, error, hasEntries, entries,];
                } },
            key: (entry.cursor),
            ...{ class: "log-row" },
            ...{ class: (`lvl-${(entry.level || 'info').toLowerCase()}`) },
            'data-testid': (`log-row-${entry.cursor}`),
        });
        /** @type {__VLS_StyleScopedClasses['log-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "col-time" },
        });
        /** @type {__VLS_StyleScopedClasses['col-time']} */ ;
        (entry.timestamp || '');
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "col-level" },
        });
        /** @type {__VLS_StyleScopedClasses['col-level']} */ ;
        ((entry.level || 'info').toUpperCase());
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "col-logger" },
        });
        /** @type {__VLS_StyleScopedClasses['col-logger']} */ ;
        (entry.logger || '');
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "col-msg" },
        });
        /** @type {__VLS_StyleScopedClasses['col-msg']} */ ;
        (entry.message || '');
        if (expanded.value.has(entry.cursor) && extraFields(entry).length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "log-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['log-detail']} */ ;
            const __VLS_17 = __VLS_tryAsConstant((extraFields(entry)));
            for (const [[k, v]] of __VLS_vFor(__VLS_nonNull(__VLS_17))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (k),
                    ...{ class: "detail-field" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-field']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-key" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-key']} */ ;
                (k);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "detail-val" },
                });
                /** @type {__VLS_StyleScopedClasses['detail-val']} */ ;
                (typeof v === 'string' ? v : JSON.stringify(v));
                // @ts-ignore
                [expanded,];
            }
        }
        // @ts-ignore
        [];
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "status-bar" },
    });
    /** @type {__VLS_StyleScopedClasses['status-bar']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
    (entries.value.length);
    if (liveTail.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "tailing" },
        });
        /** @type {__VLS_StyleScopedClasses['tailing']} */ ;
        let __VLS_18;
        /** @ts-ignore @type { | typeof Circle} */
        Circle;
        // @ts-ignore
        const __VLS_19 = __VLS_asFunctionalComponent1(__VLS_18, new {}({
            // @ts-ignore
            fill: "currentColor",
        }));
        const __VLS_20 = __VLS_19({
            fill: "currentColor",
        }, ...__VLS_functionalComponentArgsRest(__VLS_19));
    }
    else if (loading.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
    }
    // @ts-ignore
    [liveTail, loading, entries,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
