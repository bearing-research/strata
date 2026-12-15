/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Check, Circle, TriangleAlert, X } from '@lucide/vue';
import { computed } from 'vue';
import { useNotebook } from '../stores/notebook';
const { defineProps, } = {};
const props = defineProps();
const { cellMap, runCellTests, updateTestSource, closeTests } = useNotebook();
const cell = computed(() => cellMap.value.get(props.cellId));
const result = computed(() => cell.value?.testResult ?? null);
const running = computed(() => cell.value?.testStatus === 'running');
const cellLabel = computed(() => {
    const c = cell.value;
    if (c?.annotations?.name)
        return c.annotations.name;
    return props.cellId.slice(0, 8);
});
const testSource = computed({
    get: () => cell.value?.testSource ?? '',
    set: (v) => updateTestSource(props.cellId, v),
});
const summary = computed(() => {
    const r = result.value;
    if (!r)
        return '';
    const parts = [];
    if (r.passed)
        parts.push(`${r.passed} passed`);
    if (r.failed)
        parts.push(`${r.failed} failed`);
    if (r.errored)
        parts.push(`${r.errored} errored`);
    if (r.skipped)
        parts.push(`${r.skipped} skipped`);
    return parts.length ? parts.join(' · ') : 'no tests';
});
const summaryClass = computed(() => {
    const r = result.value;
    if (!r)
        return '';
    if (r.errored > 0)
        return 'summary--error';
    if (r.failed > 0)
        return 'summary--fail';
    return 'summary--pass';
});
const ranAtLabel = computed(() => {
    const r = result.value;
    if (!r || !r.ranAt)
        return '';
    return new Date(r.ranAt).toLocaleTimeString();
});
function outcomeIcon(outcome) {
    if (outcome === 'passed')
        return Check;
    if (outcome === 'failed')
        return X;
    if (outcome === 'skipped')
        return Circle;
    return TriangleAlert;
}
function run() {
    if (!running.value)
        runCellTests(props.cellId);
}
function handleKeydown(e) {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
        e.preventDefault();
        run();
    }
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
const __VLS_dotValueBindings = () => ({
    running: {},
    result: {},
    ranAtLabel: {},
});
const __VLS_template = () => {
    const { running, result, ranAtLabel } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['tests-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-close-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-run-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-run-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-callout']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-mark']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-mark']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-mark']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-mark']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-row--error']} */ ;
    /** @type {__VLS_StyleScopedClasses['tests-message']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "tests-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "tests-header" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "tests-title" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-title']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    (__VLS_unwrap(cellLabel, {})[0]);
    if (running.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "tests-running" },
        });
        /** @type {__VLS_StyleScopedClasses['tests-running']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(closeTests, {})[0](__VLS_ctx.cellId));
                // @ts-ignore
                [cellLabel, running, closeTests, cellId,];
            } },
        ...{ class: "tests-close-btn" },
        title: "Close tests panel",
        'aria-label': "Close tests panel",
    });
    /** @type {__VLS_StyleScopedClasses['tests-close-btn']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof X} */
    X;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "tests-editor-wrap" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-editor-wrap']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.textarea, __VLS_intrinsics.textarea)({
        ...{ onKeydown: (handleKeydown) },
        value: (__VLS_unwrap(testSource, {})[0]),
        ...{ class: "tests-editor" },
        spellcheck: "false",
        placeholder: "def test_x(cell):  # cell.X = a def or upstream input&#10;    assert cell.featurize(cell.trips).num_rows == 100",
    });
    /** @type {__VLS_StyleScopedClasses['tests-editor']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "tests-editor-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-editor-actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "tests-hint" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-hint']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (run) },
        ...{ class: "tests-run-btn" },
        disabled: (running.value),
    });
    /** @type {__VLS_StyleScopedClasses['tests-run-btn']} */ ;
    (running.value ? 'Running…' : 'Run tests');
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "tests-results" },
    });
    /** @type {__VLS_StyleScopedClasses['tests-results']} */ ;
    if (result.value?.pytestUnavailable) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "tests-callout" },
        });
        /** @type {__VLS_StyleScopedClasses['tests-callout']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    }
    else if (result.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "tests-summary-row" },
        });
        /** @type {__VLS_StyleScopedClasses['tests-summary-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "tests-summary" },
            ...{ class: (__VLS_unwrap(summaryClass, {})[0]) },
        });
        /** @type {__VLS_StyleScopedClasses['tests-summary']} */ ;
        (__VLS_unwrap(summary, {})[0]);
        if (result.value.stale) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "tests-stale-chip" },
                title: "Cell or tests changed since run",
            });
            /** @type {__VLS_StyleScopedClasses['tests-stale-chip']} */ ;
        }
        if (ranAtLabel.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "tests-ran-at" },
            });
            /** @type {__VLS_StyleScopedClasses['tests-ran-at']} */ ;
            (ranAtLabel.value);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
            ...{ class: "tests-list" },
        });
        /** @type {__VLS_StyleScopedClasses['tests-list']} */ ;
        const __VLS_5 = __VLS_tryAsConstant((result.value.tests));
        for (const [t] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                key: (t.nodeid || t.name),
                ...{ class: "tests-row" },
                ...{ class: (`tests-row--${t.outcome}`) },
            });
            /** @type {__VLS_StyleScopedClasses['tests-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "tests-row-head" },
            });
            /** @type {__VLS_StyleScopedClasses['tests-row-head']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "tests-mark" },
            });
            /** @type {__VLS_StyleScopedClasses['tests-mark']} */ ;
            const __VLS_6 = (outcomeIcon(t.outcome));
            // @ts-ignore
            const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({}));
            const __VLS_8 = __VLS_7({}, ...__VLS_functionalComponentArgsRest(__VLS_7));
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "tests-name" },
            });
            /** @type {__VLS_StyleScopedClasses['tests-name']} */ ;
            (t.name);
            if (t.message && (t.outcome === 'failed' || t.outcome === 'error')) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.pre, __VLS_intrinsics.pre)({
                    ...{ class: "tests-message" },
                });
                /** @type {__VLS_StyleScopedClasses['tests-message']} */ ;
                (t.message);
            }
            // @ts-ignore
            [running, running, testSource, result, result, result, result, summaryClass, summary, ranAtLabel, ranAtLabel,];
        }
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "tests-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['tests-empty']} */ ;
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
