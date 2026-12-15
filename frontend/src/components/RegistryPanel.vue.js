/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronRight, GitFork, Hourglass, Star } from '@lucide/vue';
import { computed, onMounted, ref } from 'vue';
import { useNotebook } from '../stores/notebook';
import { mergeReaders, readerLabel } from '../utils/datasetReaders';
const { notebook, registryNames, registryLocalReaders, registryPending, registryAudit, registryLoading, registryError, refreshRegistryAction, setAliasAction, approvePendingAction, rejectPendingAction, openLineageAction, pushToast, } = useNotebook();
const auditOpen = ref(false);
const busy = ref(null); // key of the row currently mutating
const openMenu = ref(null); // name whose Promote menu is open
onMounted(() => {
    void refreshRegistryAction();
});
async function promote(name, alias, artifactId, version) {
    openMenu.value = null;
    busy.value = `${name}:${alias}`;
    try {
        const result = await setAliasAction(name, alias, artifactId, version);
        if (result.status === 'pending') {
            pushToast(`${alias} change pending approval`, 'info');
        }
        else if (result.status === 'unchanged') {
            pushToast(`${name} → ${alias} (no change)`, 'info');
        }
        else {
            pushToast(`${name} → ${alias}`, 'success');
        }
    }
    catch (err) {
        pushToast(err instanceof Error ? err.message : `Failed to set ${alias}`, 'error');
    }
    finally {
        busy.value = null;
    }
}
async function approve(change) {
    const { name, alias } = change;
    busy.value = `pending:${name}:${alias}`;
    try {
        await approvePendingAction(change);
        pushToast(`approved ${name}@${alias}`, 'success');
    }
    catch (err) {
        pushToast(err instanceof Error ? err.message : 'Approve failed', 'error');
    }
    finally {
        busy.value = null;
    }
}
async function reject(change) {
    const { name, alias } = change;
    busy.value = `pending:${name}:${alias}`;
    try {
        await rejectPendingAction(change);
        pushToast(`rejected ${name}@${alias}`, 'info');
    }
    catch (err) {
        pushToast(err instanceof Error ? err.message : 'Reject failed', 'error');
    }
    finally {
        busy.value = null;
    }
}
function fmtTime(epoch) {
    if (!epoch)
        return '';
    return new Date(epoch * 1000).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}
const cellNames = computed(() => {
    const names = {};
    for (const cell of notebook.cells) {
        if (cell.annotations?.name)
            names[cell.id] = cell.annotations.name;
    }
    return names;
});
function readersOf(row) {
    return mergeReaders(row.readers, registryLocalReaders.value[row.name] || []);
}
function tagList(tags) {
    return Object.entries(tags)
        .map(([k, v]) => `${k}=${v}`)
        .join('  ');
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
void {};
void {};
void {};
void {};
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
    registryError: {},
    registryPending: {},
    busy: {},
    registryLoading: {},
    registryNames: {},
    notebook: {},
    openMenu: {},
    auditOpen: {},
    registryAudit: {},
});
const __VLS_template = () => {
    const { registryError, registryPending, busy, registryLoading, registryNames, notebook, openMenu, auditOpen, registryAudit } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['names-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['names-table']} */ ;
    /** @type {__VLS_StyleScopedClasses['chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
    /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
    /** @type {__VLS_StyleScopedClasses['lineage-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['empty']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "registry-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['registry-panel']} */ ;
    if (registryError.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "registry-error" },
        });
        /** @type {__VLS_StyleScopedClasses['registry-error']} */ ;
        (registryError.value);
    }
    if (registryPending.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
            ...{ class: "pending" },
        });
        /** @type {__VLS_StyleScopedClasses['pending']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "section-label" },
        });
        /** @type {__VLS_StyleScopedClasses['section-label']} */ ;
        let __VLS_0;
        /** @ts-ignore @type { | typeof Hourglass} */
        Hourglass;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
        const __VLS_5 = __VLS_tryAsConstant((registryPending.value));
        for (const [p] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                key: (`${p.name}:${p.alias}`),
                ...{ class: "pending-row" },
            });
            /** @type {__VLS_StyleScopedClasses['pending-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "pending-target" },
            });
            /** @type {__VLS_StyleScopedClasses['pending-target']} */ ;
            (p.name);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "chip alias" },
            });
            /** @type {__VLS_StyleScopedClasses['chip']} */ ;
            /** @type {__VLS_StyleScopedClasses['alias']} */ ;
            (p.alias);
            (p.version);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "pending-actions" },
            });
            /** @type {__VLS_StyleScopedClasses['pending-actions']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(registryPending.value.length))
                            throw 0;
                        return (approve(p));
                        // @ts-ignore
                        [registryError, registryError, registryPending, registryPending,];
                    } },
                ...{ class: "btn approve" },
                disabled: (busy.value === `pending:${p.name}:${p.alias}`),
            });
            /** @type {__VLS_StyleScopedClasses['btn']} */ ;
            /** @type {__VLS_StyleScopedClasses['approve']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(registryPending.value.length))
                            throw 0;
                        return (reject(p));
                        // @ts-ignore
                        [busy,];
                    } },
                ...{ class: "btn reject" },
                disabled: (busy.value === `pending:${p.name}:${p.alias}`),
            });
            /** @type {__VLS_StyleScopedClasses['btn']} */ ;
            /** @type {__VLS_StyleScopedClasses['reject']} */ ;
            // @ts-ignore
            [busy,];
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
        ...{ class: "names" },
    });
    /** @type {__VLS_StyleScopedClasses['names']} */ ;
    if (registryLoading.value && !registryNames.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "empty" },
        });
        /** @type {__VLS_StyleScopedClasses['empty']} */ ;
    }
    else if (!registryNames.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "empty" },
        });
        /** @type {__VLS_StyleScopedClasses['empty']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.table, __VLS_intrinsics.table)({
            ...{ class: "names-table" },
        });
        /** @type {__VLS_StyleScopedClasses['names-table']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.thead, __VLS_intrinsics.thead)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.th, __VLS_intrinsics.th)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.tbody, __VLS_intrinsics.tbody)({});
        const __VLS_6 = __VLS_tryAsConstant((registryNames.value));
        for (const [n] of __VLS_vFor(__VLS_nonNull(__VLS_6))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.tr, __VLS_intrinsics.tr)({
                key: (`${n.tenant ?? ''}:${n.name}`),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "name" },
            });
            /** @type {__VLS_StyleScopedClasses['name']} */ ;
            (n.name);
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "aliases" },
            });
            /** @type {__VLS_StyleScopedClasses['aliases']} */ ;
            const __VLS_7 = __VLS_tryAsConstant((n.aliases));
            for (const [ver, alias] of __VLS_vFor(__VLS_nonNull(__VLS_7))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    key: (alias),
                    ...{ class: "chip" },
                    ...{ class: ({ champ: alias === 'champion' }) },
                });
                /** @type {__VLS_StyleScopedClasses['chip']} */ ;
                /** @type {__VLS_StyleScopedClasses['champ']} */ ;
                if (alias === 'champion') {
                    let __VLS_8;
                    /** @ts-ignore @type { | typeof Star} */
                    Star;
                    // @ts-ignore
                    const __VLS_9 = __VLS_asFunctionalComponent1(__VLS_8, new {}({
                        // @ts-ignore
                        fill: "currentColor",
                    }));
                    const __VLS_10 = __VLS_9({
                        fill: "currentColor",
                    }, ...__VLS_functionalComponentArgsRest(__VLS_9));
                }
                (alias);
                (ver);
                // @ts-ignore
                [registryLoading, registryNames, registryNames, registryNames,];
            }
            if (!Object.keys(n.aliases).length) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "muted" },
                });
                /** @type {__VLS_StyleScopedClasses['muted']} */ ;
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "latest" },
            });
            /** @type {__VLS_StyleScopedClasses['latest']} */ ;
            (n.version);
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "tags" },
            });
            /** @type {__VLS_StyleScopedClasses['tags']} */ ;
            (tagList(n.tags) || 'none');
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "readers" },
            });
            /** @type {__VLS_StyleScopedClasses['readers']} */ ;
            const __VLS_13 = __VLS_tryAsConstant((readersOf(n)));
            for (const [r] of __VLS_vFor(__VLS_nonNull(__VLS_13))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    key: (`${r.notebook_id}/${r.cell_id}`),
                    ...{ class: "chip" },
                    title: (`notebook ${r.notebook_id}, cell ${r.cell_id}, reads ${r.reference}`),
                });
                /** @type {__VLS_StyleScopedClasses['chip']} */ ;
                (__VLS_unwrap(readerLabel, {})[0](r, notebook.value.id, __VLS_unwrap(cellNames, {})[0]));
                // @ts-ignore
                [readerLabel, notebook, cellNames,];
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.td, __VLS_intrinsics.td)({
                ...{ class: "promote" },
            });
            /** @type {__VLS_StyleScopedClasses['promote']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "promote-wrap" },
            });
            /** @type {__VLS_StyleScopedClasses['promote-wrap']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!!(registryLoading.value && !registryNames.value.length))
                            throw 0;
                        if (!!(!registryNames.value.length))
                            throw 0;
                        return (openMenu.value = openMenu.value === n.name ? null : n.name);
                        // @ts-ignore
                        [openMenu, openMenu,];
                    } },
                ...{ class: "btn promote-btn" },
                disabled: (busy.value?.startsWith(`${n.name}:`)),
            });
            /** @type {__VLS_StyleScopedClasses['btn']} */ ;
            /** @type {__VLS_StyleScopedClasses['promote-btn']} */ ;
            let __VLS_14;
            /** @ts-ignore @type { | typeof ChevronDown} */
            ChevronDown;
            // @ts-ignore
            const __VLS_15 = __VLS_asFunctionalComponent1(__VLS_14, new {}({}));
            const __VLS_16 = __VLS_15({}, ...__VLS_functionalComponentArgsRest(__VLS_15));
            if (openMenu.value === n.name) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "promote-menu" },
                });
                /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(registryLoading.value && !registryNames.value.length))
                                throw 0;
                            if (!!(!registryNames.value.length))
                                throw 0;
                            if (!(openMenu.value === n.name))
                                throw 0;
                            return (promote(n.name, 'champion', n.artifact_id, n.version));
                            // @ts-ignore
                            [busy, openMenu,];
                        } },
                });
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!!(registryLoading.value && !registryNames.value.length))
                                throw 0;
                            if (!!(!registryNames.value.length))
                                throw 0;
                            if (!(openMenu.value === n.name))
                                throw 0;
                            return (promote(n.name, 'candidate', n.artifact_id, n.version));
                            // @ts-ignore
                            [];
                        } },
                });
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!!(registryLoading.value && !registryNames.value.length))
                            throw 0;
                        if (!!(!registryNames.value.length))
                            throw 0;
                        return (__VLS_unwrap(openLineageAction, {})[0](n.artifact_id, n.version, n.name));
                        // @ts-ignore
                        [openLineageAction,];
                    } },
                ...{ class: "lineage-btn" },
                title: "View lineage",
                'aria-label': "View lineage",
            });
            /** @type {__VLS_StyleScopedClasses['lineage-btn']} */ ;
            let __VLS_19;
            /** @ts-ignore @type { | typeof GitFork} */
            GitFork;
            // @ts-ignore
            const __VLS_20 = __VLS_asFunctionalComponent1(__VLS_19, new {}({}));
            const __VLS_21 = __VLS_20({}, ...__VLS_functionalComponentArgsRest(__VLS_20));
            // @ts-ignore
            [];
        }
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.section, __VLS_intrinsics.section)({
        ...{ class: "audit" },
    });
    /** @type {__VLS_StyleScopedClasses['audit']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (auditOpen.value = !auditOpen.value);
                // @ts-ignore
                [auditOpen, auditOpen,];
            } },
        ...{ class: "section-label toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['section-label']} */ ;
    /** @type {__VLS_StyleScopedClasses['toggle']} */ ;
    if (auditOpen.value) {
        let __VLS_24;
        /** @ts-ignore @type { | typeof ChevronDown} */
        ChevronDown;
        // @ts-ignore
        const __VLS_25 = __VLS_asFunctionalComponent1(__VLS_24, new {}({}));
        const __VLS_26 = __VLS_25({}, ...__VLS_functionalComponentArgsRest(__VLS_25));
    }
    else {
        let __VLS_29;
        /** @ts-ignore @type { | typeof ChevronRight} */
        ChevronRight;
        // @ts-ignore
        const __VLS_30 = __VLS_asFunctionalComponent1(__VLS_29, new {}({}));
        const __VLS_31 = __VLS_30({}, ...__VLS_functionalComponentArgsRest(__VLS_30));
    }
    (registryAudit.value.length);
    if (auditOpen.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "audit-rows" },
        });
        /** @type {__VLS_StyleScopedClasses['audit-rows']} */ ;
        const __VLS_34 = __VLS_tryAsConstant((registryAudit.value));
        for (const [e, i] of __VLS_vFor(__VLS_nonNull(__VLS_34))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                key: (i),
                ...{ class: "audit-row" },
            });
            /** @type {__VLS_StyleScopedClasses['audit-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "audit-time" },
            });
            /** @type {__VLS_StyleScopedClasses['audit-time']} */ ;
            (fmtTime(e.at));
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "audit-action" },
            });
            /** @type {__VLS_StyleScopedClasses['audit-action']} */ ;
            (e.action);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "audit-target" },
            });
            /** @type {__VLS_StyleScopedClasses['audit-target']} */ ;
            (e.name);
            if (e.alias) {
                (e.alias);
            }
            if (e.version) {
                (e.version);
            }
            if (e.actor) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "audit-actor" },
                });
                /** @type {__VLS_StyleScopedClasses['audit-actor']} */ ;
                (e.actor);
            }
            // @ts-ignore
            [auditOpen, auditOpen, registryAudit, registryAudit,];
        }
        if (!registryAudit.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "empty" },
            });
            /** @type {__VLS_StyleScopedClasses['empty']} */ ;
        }
    }
    // @ts-ignore
    [registryAudit,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
