/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronRight, ChevronUp, RotateCw } from '@lucide/vue';
import { computed, ref } from 'vue';
import { useNotebook } from '../stores/notebook';
const { notebook, connected, getConnectionSchemaAction } = useNotebook();
const showPanel = ref(false);
const states = ref({});
const connectionCount = computed(() => notebook.connections.length);
function getState(name) {
    if (!states.value[name]) {
        states.value[name] = {
            status: 'idle',
            tables: [],
            error: null,
            expanded: false,
            expandedTables: new Set(),
        };
    }
    return states.value[name];
}
async function loadSchema(name, force = false) {
    const state = getState(name);
    if (state.status === 'loading')
        return;
    if (state.status === 'ready' && !force)
        return;
    state.status = 'loading';
    state.error = null;
    try {
        const res = await getConnectionSchemaAction(name);
        state.tables = (res.tables || []).map((t) => ({
            catalog: t.catalog,
            schema: t.schema,
            name: t.name,
            columns: (t.columns || []).map((c) => ({
                name: c.name,
                type: c.type,
                nullable: c.nullable,
            })),
        }));
        state.status = 'ready';
    }
    catch (err) {
        state.status = 'error';
        state.error = err instanceof Error ? err.message : String(err);
    }
}
async function toggleConnection(name) {
    const state = getState(name);
    state.expanded = !state.expanded;
    if (state.expanded && state.status === 'idle') {
        await loadSchema(name);
    }
}
function toggleTable(name, tableKey) {
    const state = getState(name);
    if (state.expandedTables.has(tableKey)) {
        state.expandedTables.delete(tableKey);
    }
    else {
        state.expandedTables.add(tableKey);
    }
    // Trigger reactivity on the Set.
    state.expandedTables = new Set(state.expandedTables);
}
function tableKey(t) {
    return [t.catalog, t.schema, t.name].filter(Boolean).join('.');
}
function nullabilityLabel(col) {
    if (col.nullable === null)
        return '';
    return col.nullable ? '' : ' NOT NULL';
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
void {};
const __VLS_dotValueBindings = () => ({
    showPanel: {},
    connectionCount: {},
    notebook: {},
    connected: {},
});
const __VLS_template = () => {
    const { showPanel, connectionCount, notebook, connected } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['schema-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['schema-error']} */ ;
    /** @type {__VLS_StyleScopedClasses['table-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['column-list']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "schema-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['schema-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "schema-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['schema-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "schema-count" },
    });
    /** @type {__VLS_StyleScopedClasses['schema-count']} */ ;
    (connectionCount.value);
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
            ...{ class: "schema-content" },
        });
        /** @type {__VLS_StyleScopedClasses['schema-content']} */ ;
        if (connectionCount.value === 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "schema-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['schema-empty']} */ ;
        }
        const __VLS_10 = __VLS_tryAsConstant((notebook.value.connections));
        for (const [conn] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                key: (conn.name),
                ...{ class: "conn-block" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-block']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-header" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(showPanel.value))
                            throw 0;
                        return (toggleConnection(conn.name));
                        // @ts-ignore
                        [showPanel, showPanel, connectionCount, connectionCount, notebook,];
                    } },
                ...{ class: "conn-toggle" },
                disabled: (!connected.value),
            });
            /** @type {__VLS_StyleScopedClasses['conn-toggle']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "caret" },
            });
            /** @type {__VLS_StyleScopedClasses['caret']} */ ;
            if (getState(conn.name).expanded) {
                let __VLS_11;
                /** @ts-ignore @type { | typeof ChevronDown} */
                ChevronDown;
                // @ts-ignore
                const __VLS_12 = __VLS_asFunctionalComponent1(__VLS_11, new {}({}));
                const __VLS_13 = __VLS_12({}, ...__VLS_functionalComponentArgsRest(__VLS_12));
            }
            else {
                let __VLS_16;
                /** @ts-ignore @type { | typeof ChevronRight} */
                ChevronRight;
                // @ts-ignore
                const __VLS_17 = __VLS_asFunctionalComponent1(__VLS_16, new {}({}));
                const __VLS_18 = __VLS_17({}, ...__VLS_functionalComponentArgsRest(__VLS_17));
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "conn-name" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-name']} */ ;
            (conn.name);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "conn-driver" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-driver']} */ ;
            (conn.driver);
            if (getState(conn.name).expanded) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(showPanel.value))
                                throw 0;
                            if (!(getState(conn.name).expanded))
                                throw 0;
                            return (loadSchema(conn.name, true));
                            // @ts-ignore
                            [connected,];
                        } },
                    ...{ class: "conn-refresh" },
                    disabled: (!connected.value || getState(conn.name).status === 'loading'),
                    title: "Re-fetch schema",
                    'aria-label': "Re-fetch schema",
                });
                /** @type {__VLS_StyleScopedClasses['conn-refresh']} */ ;
                let __VLS_21;
                /** @ts-ignore @type { | typeof RotateCw} */
                RotateCw;
                // @ts-ignore
                const __VLS_22 = __VLS_asFunctionalComponent1(__VLS_21, new {}({}));
                const __VLS_23 = __VLS_22({}, ...__VLS_functionalComponentArgsRest(__VLS_22));
            }
            if (getState(conn.name).expanded) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "conn-body" },
                });
                /** @type {__VLS_StyleScopedClasses['conn-body']} */ ;
                if (getState(conn.name).status === 'loading') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "schema-status" },
                    });
                    /** @type {__VLS_StyleScopedClasses['schema-status']} */ ;
                }
                else if (getState(conn.name).status === 'error') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "schema-error" },
                    });
                    /** @type {__VLS_StyleScopedClasses['schema-error']} */ ;
                    (getState(conn.name).error);
                }
                else if (getState(conn.name).status === 'ready' && getState(conn.name).tables.length === 0) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                        ...{ class: "schema-status" },
                    });
                    /** @type {__VLS_StyleScopedClasses['schema-status']} */ ;
                }
                else if (getState(conn.name).status === 'ready') {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                        ...{ class: "table-list" },
                    });
                    /** @type {__VLS_StyleScopedClasses['table-list']} */ ;
                    const __VLS_26 = __VLS_tryAsConstant((getState(conn.name).tables));
                    for (const [t] of __VLS_vFor(__VLS_nonNull(__VLS_26))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                            key: (tableKey(t)),
                            ...{ class: "table-item" },
                        });
                        /** @type {__VLS_StyleScopedClasses['table-item']} */ ;
                        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                            ...{ onClick: (...[$event]) => {
                                    void $event;
                                    if (!(showPanel.value))
                                        throw 0;
                                    if (!(getState(conn.name).expanded))
                                        throw 0;
                                    if (!!(getState(conn.name).status === 'loading'))
                                        throw 0;
                                    if (!!(getState(conn.name).status === 'error'))
                                        throw 0;
                                    if (!!(getState(conn.name).status === 'ready' && getState(conn.name).tables.length === 0))
                                        throw 0;
                                    if (!(getState(conn.name).status === 'ready'))
                                        throw 0;
                                    return (toggleTable(conn.name, tableKey(t)));
                                    // @ts-ignore
                                    [connected,];
                                } },
                            ...{ class: "table-toggle" },
                        });
                        /** @type {__VLS_StyleScopedClasses['table-toggle']} */ ;
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "caret" },
                        });
                        /** @type {__VLS_StyleScopedClasses['caret']} */ ;
                        if (getState(conn.name).expandedTables.has(tableKey(t))) {
                            let __VLS_27;
                            /** @ts-ignore @type { | typeof ChevronDown} */
                            ChevronDown;
                            // @ts-ignore
                            const __VLS_28 = __VLS_asFunctionalComponent1(__VLS_27, new {}({}));
                            const __VLS_29 = __VLS_28({}, ...__VLS_functionalComponentArgsRest(__VLS_28));
                        }
                        else {
                            let __VLS_32;
                            /** @ts-ignore @type { | typeof ChevronRight} */
                            ChevronRight;
                            // @ts-ignore
                            const __VLS_33 = __VLS_asFunctionalComponent1(__VLS_32, new {}({}));
                            const __VLS_34 = __VLS_33({}, ...__VLS_functionalComponentArgsRest(__VLS_33));
                        }
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "table-name" },
                        });
                        /** @type {__VLS_StyleScopedClasses['table-name']} */ ;
                        (t.name);
                        if (t.schema) {
                            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                                ...{ class: "table-qualifier" },
                            });
                            /** @type {__VLS_StyleScopedClasses['table-qualifier']} */ ;
                            (t.schema);
                        }
                        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                            ...{ class: "table-col-count" },
                        });
                        /** @type {__VLS_StyleScopedClasses['table-col-count']} */ ;
                        (t.columns.length);
                        if (getState(conn.name).expandedTables.has(tableKey(t))) {
                            __VLS_asFunctionalElement1(__VLS_intrinsics.ul, __VLS_intrinsics.ul)({
                                ...{ class: "column-list" },
                            });
                            /** @type {__VLS_StyleScopedClasses['column-list']} */ ;
                            const __VLS_37 = __VLS_tryAsConstant((t.columns));
                            for (const [col] of __VLS_vFor(__VLS_nonNull(__VLS_37))) {
                                __VLS_asFunctionalElement1(__VLS_intrinsics.li, __VLS_intrinsics.li)({
                                    key: (col.name),
                                    ...{ class: "column-item" },
                                });
                                /** @type {__VLS_StyleScopedClasses['column-item']} */ ;
                                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                                    ...{ class: "column-name" },
                                });
                                /** @type {__VLS_StyleScopedClasses['column-name']} */ ;
                                (col.name);
                                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                                    ...{ class: "column-type" },
                                });
                                /** @type {__VLS_StyleScopedClasses['column-type']} */ ;
                                (col.type);
                                (nullabilityLabel(col));
                                // @ts-ignore
                                [];
                            }
                        }
                        // @ts-ignore
                        [];
                    }
                }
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
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
