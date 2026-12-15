/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { X } from '@lucide/vue';
import { historyShortcuts } from '../composables/editorKeymaps';
const { defineProps, defineEmits, } = {};
const __VLS_props = defineProps();
const emit = defineEmits();
const history = historyShortcuts(/Mac|iPhone|iPad/.test(navigator.platform));
const groups = [
    {
        title: 'Editing a cell',
        shortcuts: [
            { keys: 'Shift + Enter', description: 'Run, then go to the next cell (adds one at the end)' },
            { keys: 'Alt + Enter', description: 'Run, then insert a cell below' },
            { keys: 'Mod + Shift + Enter', description: 'Rerun (bypass cache)' },
            { keys: 'Up / Down', description: 'From the first or last line: the previous or next cell' },
            { keys: 'Esc', description: 'Leave the editor, selecting the cell' },
            { keys: history.undo, description: 'Undo' },
            { keys: history.redo, description: 'Redo' },
        ],
    },
    {
        title: 'A cell selected',
        shortcuts: [
            { keys: 'Enter', description: 'Edit the cell' },
            { keys: 'Shift + Enter', description: 'Run, then go to the next cell' },
            { keys: 'A', description: 'Insert a cell above' },
            { keys: 'B', description: 'Insert a cell below' },
            { keys: 'Up / Down', description: 'Select the previous or next cell (also K / J)' },
        ],
    },
    {
        title: 'Anywhere else',
        shortcuts: [
            { keys: '?', description: 'Show keyboard shortcuts' },
            { keys: 'Esc', description: 'Close modal' },
        ],
    },
];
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
    /** @type {__VLS_StyleScopedClasses['shortcuts-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-close']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
    if (__VLS_ctx.visible) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(__VLS_ctx.visible))
                        throw 0;
                    return (__VLS_unwrap(emit, {})[0]('close'));
                    // @ts-ignore
                    [visible, emit,];
                } },
            ...{ class: "shortcuts-overlay" },
        });
        /** @type {__VLS_StyleScopedClasses['shortcuts-overlay']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ onClick: () => { } },
            ...{ class: "shortcuts-dialog" },
            role: "dialog",
            'aria-modal': "true",
        });
        /** @type {__VLS_StyleScopedClasses['shortcuts-dialog']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "shortcuts-header" },
        });
        /** @type {__VLS_StyleScopedClasses['shortcuts-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.h2, __VLS_intrinsics.h2)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    if (!(__VLS_ctx.visible))
                        throw 0;
                    return (__VLS_unwrap(emit, {})[0]('close'));
                    // @ts-ignore
                    [emit,];
                } },
            ...{ class: "shortcuts-close" },
            'aria-label': "Close",
        });
        /** @type {__VLS_StyleScopedClasses['shortcuts-close']} */ ;
        let __VLS_0;
        /** @ts-ignore @type { | typeof X} */
        X;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
        const __VLS_5 = __VLS_tryAsConstant((__VLS_unwrap(groups, {})[0]));
        for (const [group] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.table, __VLS_intrinsics.table)({
                key: (group.title),
                ...{ class: "shortcuts-table" },
            });
            /** @type {__VLS_StyleScopedClasses['shortcuts-table']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.caption, __VLS_intrinsics.caption)({});
            (group.title);
            __VLS_asFunctionalElement1(__VLS_intrinsics.tbody, __VLS_intrinsics.tbody)({});
            const __VLS_6 = __VLS_tryAsConstant((group.shortcuts));
            for (const [s] of __VLS_vFor(__VLS_nonNull(__VLS_6))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({
                    key: (s.keys),
                });
                __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                    ...{ class: "shortcut-keys" },
                });
                /** @type {__VLS_StyleScopedClasses['shortcut-keys']} */ ;
                const __VLS_7 = __VLS_tryAsConstant((s.keys.split(' + ')));
                for (const [part, i] of __VLS_vFor(__VLS_nonNull(__VLS_7))) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.kbd, __VLS_intrinsics.kbd)({
                        key: (i),
                    });
                    if (i > 0) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "key-separator" },
                        });
                        /** @type {__VLS_StyleScopedClasses['key-separator']} */ ;
                    }
                    (part);
                    // @ts-ignore
                    [groups,];
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                    ...{ class: "shortcut-desc" },
                });
                /** @type {__VLS_StyleScopedClasses['shortcut-desc']} */ ;
                (s.description);
                // @ts-ignore
                [];
            }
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
