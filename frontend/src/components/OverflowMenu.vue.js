/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Ellipsis } from '@lucide/vue';
import { onBeforeUnmount, onMounted, ref } from 'vue';
const { defineProps, withDefaults, } = {};
const props = withDefaults(defineProps(), { variant: 'header', testid: 'notebook-overflow-trigger', active: false });
const open = ref(false);
const root = ref(null);
function onDocumentClick(event) {
    const el = root.value;
    if (open.value && el && event.target instanceof Node && !el.contains(event.target)) {
        open.value = false;
    }
}
function onKeydown(event) {
    if (open.value && event.key === 'Escape')
        open.value = false;
}
onMounted(() => {
    document.addEventListener('click', onDocumentClick);
    document.addEventListener('keydown', onKeydown);
});
onBeforeUnmount(() => {
    document.removeEventListener('click', onDocumentClick);
    document.removeEventListener('keydown', onKeydown);
});
const __VLS_defaults = { variant: 'header', testid: 'notebook-overflow-trigger', active: false };
void __VLS_defaults;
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
const __VLS_dotValueBindings = () => ({
    open: {},
});
const __VLS_template = () => {
    const { open } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-gutter']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-gutter']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-gutter']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['is-open']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-gutter']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-gutter']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-item']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ref: "root",
        ...{ class: "overflow-menu" },
        ...{ class: (`overflow-${props.variant}`) },
    });
    /** @type {__VLS_StyleScopedClasses['overflow-menu']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (open.value = !open.value);
                // @ts-ignore
                [open, open,];
            } },
        type: "button",
        ...{ class: "overflow-trigger" },
        ...{ class: ({ 'is-open': open.value, active: props.active }) },
        'aria-label': "More actions",
        'aria-haspopup': "true",
        'aria-expanded': (open.value),
        'data-testid': (props.testid),
        title: "More actions",
    });
    /** @type {__VLS_StyleScopedClasses['overflow-trigger']} */ ;
    /** @type {__VLS_StyleScopedClasses['active']} */ ;
    /** @type {__VLS_StyleScopedClasses['is-open']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof Ellipsis} */
    Ellipsis;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    if (open.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(open.value))
                        throw 0;
                    return (open.value = false);
                    // @ts-ignore
                    [open, open, open, open,];
                } },
            ...{ class: "overflow-dropdown" },
            role: "menu",
        });
        /** @type {__VLS_StyleScopedClasses['overflow-dropdown']} */ ;
        var __VLS_5 = {};
    }
    var __VLS_6 = __VLS_5;
    // @ts-ignore
    [];
    return {
        __VLS_Slots: {},
    };
};
void [__VLS_template, {}];
const __VLS_base = (await import('vue')).defineComponent({
    __typeProps: {},
    props: {},
});
const __VLS_export = {};
export default {};
