/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref } from 'vue';
import { useNotebook } from '../stores/notebook';
import ConnectionListEditor from './ConnectionListEditor.vue';
const { notebook, connected, updateNotebookConnectionsAction } = useNotebook();
const showPanel = ref(false);
const lastError = ref(null);
const connectionCount = computed(() => notebook.connections.length);
// What a DuckDB connection's `mounts` can name: the notebook's mounts and its cells' own,
// a SQL cell's `-- @mount` among them.
const mountNames = computed(() => [
    ...notebook.mounts.map((m) => m.name),
    ...notebook.cells.flatMap((c) => [
        ...c.mounts.map((m) => m.name),
        ...(c.annotations?.mounts ?? []).map((m) => m.name),
    ]),
]);
const catalogNames = computed(() => Object.keys(notebook.catalogs));
async function save(connections) {
    lastError.value = null;
    try {
        await updateNotebookConnectionsAction(connections);
    }
    catch (err) {
        lastError.value = err instanceof Error ? err.message : String(err);
        throw err;
    }
}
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
const __VLS_dotValueBindings = () => ({
    showPanel: {},
    notebook: {},
    connected: {},
    lastError: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, connected, lastError } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['connections-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['connections-copy']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "connections-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['connections-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "connections-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['connections-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "connection-count" },
    });
    /** @type {__VLS_StyleScopedClasses['connection-count']} */ ;
    (__VLS_unwrap(connectionCount, {})[0]);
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
            ...{ class: "connections-content" },
        });
        /** @type {__VLS_StyleScopedClasses['connections-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "connections-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['connections-copy']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        const __VLS_10 = ConnectionListEditor;
        // @ts-ignore
        const __VLS_11 = __VLS_asFunctionalComponent1(__VLS_10, new {}({
            // @ts-ignore
            ...{ 'onSave': {} },
            // @ts-ignore
            connections: (notebook.value.connections),
            // @ts-ignore
            readOnly: (!connected.value),
            // @ts-ignore
            mountNames: (__VLS_unwrap(mountNames, {})[0]),
            // @ts-ignore
            catalogNames: (__VLS_unwrap(catalogNames, {})[0]),
        }));
        const __VLS_12 = __VLS_11({
            ...{ 'onSave': {} },
            connections: (notebook.value.connections),
            readOnly: (!connected.value),
            mountNames: (__VLS_unwrap(mountNames, {})[0]),
            catalogNames: (__VLS_unwrap(catalogNames, {})[0]),
        }, ...__VLS_functionalComponentArgsRest(__VLS_11));
        let __VLS_15;
        const __VLS_16 = {
            /** @type {typeof __VLS_15.save} */
            onSave: (save),
        };
        void __VLS_16;
        var __VLS_13;
        var __VLS_14;
        if (lastError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "connections-error" },
            });
            /** @type {__VLS_StyleScopedClasses['connections-error']} */ ;
            (lastError.value);
        }
    }
    // @ts-ignore
    [showPanel, showPanel, connectionCount, notebook, connected, mountNames, catalogNames, lastError, lastError,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
