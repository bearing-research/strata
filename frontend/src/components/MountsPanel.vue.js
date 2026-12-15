/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import MountListEditor from './MountListEditor.vue';
const { defineProps, } = {};
const props = defineProps();
const { notebook, connected, updateNotebookMountsAction } = useNotebook();
const showPanel = ref(false);
watch(() => props.attention, (needed) => {
    if (needed)
        showPanel.value = true;
}, { immediate: true });
const mountCount = computed(() => notebook.mounts.length);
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
    showPanel: {},
    notebook: {},
    connected: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, connected } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['mounts-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "mounts-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['mounts-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "mounts-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['mounts-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "mount-count" },
    });
    /** @type {__VLS_StyleScopedClasses['mount-count']} */ ;
    (__VLS_unwrap(mountCount, {})[0]);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "toggle-icon" },
    });
    /** @type {__VLS_StyleScopedClasses['toggle-icon']} */ ;
    if (showPanel.value) {
        let __VLS_0;
        /** @ts-ignore @type { | typeof ChevronUp} */
        ChevronUp;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    }
    else {
        let __VLS_5;
        /** @ts-ignore @type { | typeof ChevronDown} */
        ChevronDown;
        // @ts-ignore
        const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
        const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
    }
    if (showPanel.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "mounts-content" },
        });
        /** @type {__VLS_StyleScopedClasses['mounts-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "mounts-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['mounts-copy']} */ ;
        const __VLS_10 = MountListEditor;
        // @ts-ignore
        const __VLS_11 = __VLS_asFunctionalComponent1(__VLS_10, new {}({
            // @ts-ignore
            ...{ 'onSave': {} },
            // @ts-ignore
            mounts: (notebook.value.mounts),
            // @ts-ignore
            title: "Notebook Defaults",
            // @ts-ignore
            readOnly: (!connected.value),
        }));
        const __VLS_12 = __VLS_11({
            ...{ 'onSave': {} },
            mounts: (notebook.value.mounts),
            title: "Notebook Defaults",
            readOnly: (!connected.value),
        }, ...__VLS_functionalComponentArgsRest(__VLS_11));
        let __VLS_15;
        const __VLS_16 = {
            /** @type {typeof __VLS_15.save} */
            onSave: (__VLS_unwrap(updateNotebookMountsAction, {})[0]),
        };
        void __VLS_16;
        var __VLS_13;
        var __VLS_14;
    }
    // @ts-ignore
    [showPanel, showPanel, mountCount, notebook, connected, updateNotebookMountsAction,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
