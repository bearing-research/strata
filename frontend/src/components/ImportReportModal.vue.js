/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { X } from '@lucide/vue';
/**
 * Post-Jupyter-import dialog: shows the conversion report (server Markdown,
 * sanitized by renderMarkdownToHtml) and offers to open the new notebook.
 */
import { computed } from 'vue';
import { renderMarkdownToHtml } from '../utils/markdown';
const { defineProps, defineEmits, } = {};
const props = defineProps();
const emit = defineEmits();
const reportHtml = computed(() => renderMarkdownToHtml(props.report.report_text || ''));
const hasWarnings = computed(() => props.report.warnings.length > 0);
const hasDropped = computed(() => props.report.dropped_magics.length > 0 || props.report.dropped_shells.length > 0);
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
const __VLS_dotValueBindings = () => ({
    hasDropped: {},
    hasWarnings: {},
});
const __VLS_template = () => {
    const { hasDropped, hasWarnings } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['import-report-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-close']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(emit, {})[0]('close'));
                // @ts-ignore
                [emit,];
            } },
        ...{ class: "import-report-backdrop" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-backdrop']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "import-report-modal" },
        role: "dialog",
        'aria-labelledby': "import-report-title",
    });
    /** @type {__VLS_StyleScopedClasses['import-report-modal']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
        ...{ class: "import-report-header" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.h2, __VLS_intrinsics.h2)({
        id: "import-report-title",
    });
    (__VLS_ctx.notebookName);
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(emit, {})[0]('close'));
                // @ts-ignore
                [emit, notebookName,];
            } },
        ...{ class: "import-report-close" },
        type: "button",
        'aria-label': "Close",
    });
    /** @type {__VLS_StyleScopedClasses['import-report-close']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof X} */
    X;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "import-report-summary" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-summary']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "import-report-stat" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
    (__VLS_ctx.report.code_cells);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "import-report-stat" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
    (__VLS_ctx.report.markdown_cells);
    if (__VLS_ctx.report.captured_deps.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "import-report-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
        (__VLS_ctx.report.captured_deps.length);
    }
    if (__VLS_ctx.report.translated_magics.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "import-report-stat" },
        });
        /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
        (__VLS_ctx.report.translated_magics.length);
    }
    if (__VLS_ctx.report.beside_notebook.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "import-report-stat import-report-stat-warn" },
        });
        /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
        /** @type {__VLS_StyleScopedClasses['import-report-stat-warn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
        (__VLS_ctx.report.beside_notebook.length);
    }
    if (hasDropped.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "import-report-stat import-report-stat-warn" },
        });
        /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
        /** @type {__VLS_StyleScopedClasses['import-report-stat-warn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
        (__VLS_ctx.report.dropped_magics.length + __VLS_ctx.report.dropped_shells.length);
    }
    if (hasWarnings.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "import-report-stat import-report-stat-warn" },
        });
        /** @type {__VLS_StyleScopedClasses['import-report-stat']} */ ;
        /** @type {__VLS_StyleScopedClasses['import-report-stat-warn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.strong, __VLS_intrinsics.strong)({});
        (__VLS_ctx.report.warnings.length);
        (__VLS_ctx.report.warnings.length === 1 ? '' : 's');
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div)({
        ...{ class: "import-report-body" },
    });
    const __VLS_5 = __VLS_asFunctionalDirective(__VLS_directives.vHtml, {});
    __VLS_5(__VLS_nonNull(null), { ...__VLS_directiveBindingRestFields, value: (__VLS_unwrap(reportHtml, {})[0]), }, ...__VLS_directiveHookArgsRest(__VLS_5));
    /** @type {__VLS_StyleScopedClasses['import-report-body']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.footer, __VLS_intrinsics.footer)({
        ...{ class: "import-report-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['import-report-actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(emit, {})[0]('close'));
                // @ts-ignore
                [emit, report, report, report, report, report, report, report, report, report, report, report, report, hasDropped, hasWarnings, reportHtml,];
            } },
        ...{ class: "btn btn-secondary" },
        type: "button",
    });
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn-secondary']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_unwrap(emit, {})[0]('open'));
                // @ts-ignore
                [emit,];
            } },
        ...{ class: "btn" },
        type: "button",
        'data-testid': "import-open-notebook",
    });
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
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
