/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown } from '@lucide/vue';
import { onBeforeUnmount, onMounted, ref } from 'vue';
const { defineProps, defineEmits, } = {};
// File downloads and the live embed snippet share one menu.
const OPTIONS = [
    {
        key: 'markdown',
        format: 'markdown',
        label: 'Markdown',
        description: 'Drops into GitHub, mkdocs, Confluence',
    },
    {
        key: 'html',
        format: 'html',
        label: 'HTML',
        description: 'Standalone file, syntax-highlighted',
    },
    {
        key: 'snapshot',
        format: 'html',
        appView: true,
        label: 'App snapshot',
        description: 'Widgets + outputs only, no code: a portable frozen dashboard',
    },
    {
        key: 'embed',
        embed: true,
        label: 'Embed',
        description: 'Copy an <iframe> snippet to embed the live app in another site',
    },
];
const __VLS_props = defineProps();
const emit = defineEmits();
const open = ref(false);
const root = ref(null);
function toggle() {
    open.value = !open.value;
}
function pick(opt) {
    open.value = false;
    emit('select', opt);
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
    /** @type {__VLS_StyleScopedClasses['export-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['export-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['export-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['export-option']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "root",
        ...{ class: "export-menu" },
    });
    /** @type {__VLS_StyleScopedClasses['export-menu']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (toggle) },
        type: "button",
        ...{ class: "export-trigger" },
        ...{ class: ({ 'is-open': open.value }) },
        disabled: (__VLS_ctx.disabled),
        'aria-haspopup': (true),
        'aria-expanded': (open.value),
        'data-testid': "export-menu-trigger",
        title: "Export or share this notebook",
    });
    /** @type {__VLS_StyleScopedClasses['export-trigger']} */ ;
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
            ...{ class: "export-dropdown" },
            role: "menu",
            'data-testid': "export-menu-dropdown",
        });
        /** @type {__VLS_StyleScopedClasses['export-dropdown']} */ ;
        const __VLS_5 = __VLS_tryAsConstant((__VLS_unwrap(OPTIONS, {})[0]));
        for (const [opt] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(open.value))
                            throw 0;
                        return (pick(opt));
                        // @ts-ignore
                        [open, open, open, disabled, OPTIONS,];
                    } },
                key: (opt.key),
                type: "button",
                ...{ class: "export-option" },
                role: "menuitem",
                'data-testid': (`export-option-${opt.key}`),
            });
            /** @type {__VLS_StyleScopedClasses['export-option']} */ ;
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
