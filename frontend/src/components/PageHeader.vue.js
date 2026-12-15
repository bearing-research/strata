/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowLeft, Diamond } from '@lucide/vue';
import ThemeToggle from './ThemeToggle.vue';
const { defineEmits, } = {};
const __VLS_emit = defineEmits();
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
const __VLS_template = () => {
    void {};
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['home-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumb']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-name']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['back-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['page-actions']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    /** @type {__VLS_StyleScopedClasses['crumb']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
        ...{ class: "page-header" },
        'data-testid': "page-header",
    });
    /** @type {__VLS_StyleScopedClasses['page-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "page-title" },
    });
    /** @type {__VLS_StyleScopedClasses['page-title']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_ctx.$emit('back'));
                // @ts-ignore
                [$emit,];
            } },
        type: "button",
        ...{ class: "nav-link back-btn" },
        'data-testid': "page-back",
    });
    /** @type {__VLS_StyleScopedClasses['nav-link']} */ ;
    /** @type {__VLS_StyleScopedClasses['back-btn']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof ArrowLeft} */
    ArrowLeft;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    let __VLS_5;
    /** @ts-ignore @type { | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link'] | typeof __VLS_components.routerLink | typeof __VLS_components.RouterLink | typeof __VLS_components['router-link']} */
    routerLink;
    // @ts-ignore
    const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({
        // @ts-ignore
        to: "/",
        // @ts-ignore
        ...{ class: "home-link" },
        // @ts-ignore
        title: "Back to notebooks",
    }));
    const __VLS_7 = __VLS_6({
        to: "/",
        ...{ class: "home-link" },
        title: "Back to notebooks",
    }, ...__VLS_functionalComponentArgsRest(__VLS_6));
    /** @type {__VLS_StyleScopedClasses['home-link']} */ ;
    var __VLS_8;
    const { default: __VLS_10 } = __VLS_nonNull(__VLS_8.slots);
    let __VLS_11;
    /** @ts-ignore @type { | typeof Diamond} */
    Diamond;
    // @ts-ignore
    const __VLS_12 = __VLS_asFunctionalComponent1(__VLS_11, new {}({
        // @ts-ignore
        fill: "currentColor",
    }));
    const __VLS_13 = __VLS_12({
        fill: "currentColor",
    }, ...__VLS_functionalComponentArgsRest(__VLS_12));
    // @ts-ignore
    [];
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "crumbs" },
    });
    /** @type {__VLS_StyleScopedClasses['crumbs']} */ ;
    var __VLS_16 = {};
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "page-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['page-actions']} */ ;
    var __VLS_18 = {};
    const __VLS_20 = ThemeToggle;
    // @ts-ignore
    const __VLS_21 = __VLS_asFunctionalComponent1(__VLS_20, new {}({}));
    const __VLS_22 = __VLS_21({}, ...__VLS_functionalComponentArgsRest(__VLS_21));
    var __VLS_17 = __VLS_16, __VLS_19 = __VLS_18;
    // @ts-ignore
    [];
    return {
        __VLS_Slots: {},
    };
};
void [__VLS_template, {}];
const __VLS_base = (await import('vue')).defineComponent({
    __typeEmits: {},
});
const __VLS_export = {};
export default {};
