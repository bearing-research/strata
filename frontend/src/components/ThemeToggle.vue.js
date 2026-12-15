/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Moon, Sun, SunMoon } from '@lucide/vue';
import { computed } from 'vue';
import { useTheme } from '../composables/useTheme';
const { mode, cycleMode } = useTheme();
// The icon shows the current mode; the title names the next one.
const icon = computed(() => {
    if (mode.value === 'system')
        return SunMoon;
    if (mode.value === 'light')
        return Sun;
    return Moon;
});
const label = computed(() => {
    if (mode.value === 'system')
        return 'Theme: system';
    if (mode.value === 'light')
        return 'Theme: light';
    return 'Theme: dark';
});
const nextLabel = computed(() => {
    if (mode.value === 'system')
        return 'Switch to light mode';
    if (mode.value === 'light')
        return 'Switch to dark mode';
    return 'Switch to system preference';
});
const __VLS_ctx = {};
let __VLS_components;
let __VLS_intrinsics;
let __VLS_directives;
void __VLS_ctx, __VLS_components, __VLS_intrinsics, __VLS_directives;
const __VLS_template = () => {
    void {};
    /** @type {__VLS_StyleScopedClasses['theme-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['theme-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (__VLS_unwrap(cycleMode, {})[0]) },
        type: "button",
        ...{ class: "theme-toggle" },
        title: (`${__VLS_unwrap(label, {})[0]}. ${__VLS_unwrap(nextLabel, {})[0]}`),
        'aria-label': (__VLS_unwrap(nextLabel, {})[0]),
    });
    /** @type {__VLS_StyleScopedClasses['theme-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "theme-toggle-icon" },
        'aria-hidden': "true",
    });
    /** @type {__VLS_StyleScopedClasses['theme-toggle-icon']} */ ;
    const __VLS_0 = (__VLS_unwrap(icon, {})[0]);
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    // @ts-ignore
    [cycleMode, label, nextLabel, nextLabel, icon,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
