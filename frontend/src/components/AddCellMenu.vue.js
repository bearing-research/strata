/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown } from '@lucide/vue';
import { onBeforeUnmount, onMounted, ref } from 'vue';
const { defineProps, defineEmits, } = {};
const CELL_TYPES = [
    { language: 'python', label: 'Python', description: 'Code cell (the default)' },
    { language: 'sql', label: 'SQL', description: 'Query a connected database' },
    { language: 'r', label: 'R', description: 'R cell for stats and the tidyverse' },
    { language: 'prompt', label: 'Prompt', description: 'LLM-powered template' },
    { language: 'widget', label: 'Widget', description: 'Interactive control panel' },
    { language: 'markdown', label: 'Markdown', description: 'Documentation / prose' },
];
const __VLS_props = defineProps();
const emit = defineEmits();
const open = ref(false);
const root = ref(null);
function toggle() {
    open.value = !open.value;
}
function pick(language) {
    open.value = false;
    emit('select', language);
}
function onDocumentClick(event) {
    if (!open.value)
        return;
    const el = root.value;
    if (el && event.target instanceof Node && !el.contains(event.target)) {
        open.value = false;
    }
}
function onKeydown(event) {
    if (open.value && event.key === 'Escape') {
        open.value = false;
    }
}
onMounted(() => {
    document.addEventListener('click', onDocumentClick);
    document.addEventListener('keydown', onKeydown);
});
onBeforeUnmount(() => {
    document.removeEventListener('click', onDocumentClick);
    document.removeEventListener('keydown', onKeydown);
});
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
const __VLS_dotValueBindings = () => ({
    open: {},
});
const __VLS_template = () => {
    const { open } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['add-cell-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['add-cell-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['add-cell-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['add-cell-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['add-cell-option']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "root",
        ...{ class: "add-cell-menu" },
        ...{ class: (`variant-${__VLS_ctx.variant ?? 'inline'}`) },
    });
    /** @type {__VLS_StyleScopedClasses['add-cell-menu']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (toggle) },
        type: "button",
        ...{ class: "add-cell-trigger" },
        ...{ class: ({ 'is-open': open.value }) },
        disabled: (__VLS_ctx.disabled),
        'aria-haspopup': (true),
        'aria-expanded': (open.value),
        'data-testid': "add-cell-menu-trigger",
    });
    /** @type {__VLS_StyleScopedClasses['add-cell-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['is-open']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "trigger-label" },
    });
    /** @type {__VLS_StyleScopedClasses['trigger-label']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "trigger-caret" },
        'aria-hidden': "true",
    });
    /** @type {__VLS_StyleScopedClasses['trigger-caret']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof ChevronDown} */
    ChevronDown;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    if (open.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "add-cell-dropdown" },
            role: "menu",
            'data-testid': "add-cell-menu-dropdown",
        });
        /** @type {__VLS_StyleScopedClasses['add-cell-dropdown']} */ ;
        const __VLS_5 = __VLS_tryAsConstant((__VLS_unwrap(CELL_TYPES, {})[0]));
        for (const [opt] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(open.value))
                            throw 0;
                        return (pick(opt.language));
                        // @ts-ignore
                        [variant, open, open, open, disabled, CELL_TYPES,];
                    } },
                key: (opt.language),
                type: "button",
                ...{ class: "add-cell-option" },
                role: "menuitem",
                'data-testid': (`add-cell-option-${opt.language}`),
            });
            /** @type {__VLS_StyleScopedClasses['add-cell-option']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "option-label" },
            });
            /** @type {__VLS_StyleScopedClasses['option-label']} */ ;
            (opt.label);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "option-description" },
            });
            /** @type {__VLS_StyleScopedClasses['option-description']} */ ;
            (opt.description);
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
