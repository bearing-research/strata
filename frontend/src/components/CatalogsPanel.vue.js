/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { catalogProblem, catalogsToDrafts, draftsToCatalogs, isSecretProperty, } from '../utils/catalogDraft';
const { notebook, connected, serviceMode, updateNotebookCatalogsAction } = useNotebook();
const showPanel = ref(false);
const drafts = ref([]);
// What the drafts were made from: they are edited when they no longer give it back.
const baseline = ref('{}');
const saving = ref(false);
const saveError = ref(null);
function reset() {
    drafts.value = catalogsToDrafts(notebook.catalogs);
    baseline.value = JSON.stringify(notebook.catalogs);
    saveError.value = null;
}
const dirty = computed(() => JSON.stringify(draftsToCatalogs(drafts.value)) !== baseline.value);
// Catalogs that change under drafts nobody has touched (the notebook loading, a save
// from another tab) replace them; another notebook replaces them whatever they hold.
watch(() => JSON.stringify(notebook.catalogs), () => {
    if (!dirty.value)
        reset();
}, { immediate: true });
watch(() => notebook.id, reset);
const problems = computed(() => drafts.value.map((d) => catalogProblem(d, drafts.value)));
const canSave = computed(() => connected.value && dirty.value && !saving.value && problems.value.every((p) => !p));
function addCatalog() {
    drafts.value.push({ name: '', properties: [{ key: 'type', value: '' }] });
}
async function save() {
    saving.value = true;
    saveError.value = null;
    try {
        await updateNotebookCatalogsAction(draftsToCatalogs(drafts.value));
        reset();
    }
    catch (err) {
        saveError.value = err instanceof Error ? err.message : String(err);
    }
    finally {
        saving.value = false;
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
    showPanel: {},
    notebook: {},
    serviceMode: {},
    drafts: {},
    problems: {},
    connected: {},
    dirty: {},
    canSave: {},
    saving: {},
    saveError: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, serviceMode, drafts, problems, connected, dirty, canSave, saving, saveError } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['catalogs-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalogs-note']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalogs-copy']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-remove-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-save-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-small-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['catalog-save-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "catalogs-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['catalogs-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "catalogs-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['catalogs-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "catalog-count" },
    });
    /** @type {__VLS_StyleScopedClasses['catalog-count']} */ ;
    (Object.keys(notebook.value.catalogs).length);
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
            ...{ class: "catalogs-content" },
        });
        /** @type {__VLS_StyleScopedClasses['catalogs-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "catalogs-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['catalogs-copy']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        if (serviceMode.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "catalogs-note" },
            });
            /** @type {__VLS_StyleScopedClasses['catalogs-note']} */ ;
        }
        if (drafts.value.length === 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "catalogs-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['catalogs-empty']} */ ;
        }
        const __VLS_10 = __VLS_tryAsConstant((drafts.value));
        for (const [draft, i] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                key: (i),
                ...{ class: "catalog-row" },
                ...{ class: ({ 'has-error': problems.value[i] }) },
            });
            /** @type {__VLS_StyleScopedClasses['catalog-row']} */ ;
            /** @type {__VLS_StyleScopedClasses['has-error']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "catalog-row-header" },
            });
            /** @type {__VLS_StyleScopedClasses['catalog-row-header']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ class: "catalog-name-input" },
                placeholder: "name (lake)",
                disabled: (!connected.value),
            });
            (draft.name);
            /** @type {__VLS_StyleScopedClasses['catalog-name-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(showPanel.value))
                            throw 0;
                        return (drafts.value.splice(i, 1));
                        // @ts-ignore
                        [showPanel, showPanel, notebook, serviceMode, drafts, drafts, drafts, problems, connected,];
                    } },
                ...{ class: "catalog-remove-btn" },
                title: "Remove catalog",
                disabled: (!connected.value),
            });
            /** @type {__VLS_StyleScopedClasses['catalog-remove-btn']} */ ;
            const __VLS_11 = __VLS_tryAsConstant((draft.properties));
            for (const [prop, j] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (j),
                    ...{ class: "catalog-prop" },
                });
                /** @type {__VLS_StyleScopedClasses['catalog-prop']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    placeholder: "property (type, uri, glue.id)",
                    disabled: (!connected.value),
                });
                (prop.key);
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    placeholder: "value",
                    ...{ class: ({
                            'literal-secret': prop.value.trim() && __VLS_unwrap(isSecretProperty, {})[0](prop.key, prop.value),
                        }) },
                    disabled: (!connected.value),
                });
                (prop.value);
                /** @type {__VLS_StyleScopedClasses['literal-secret']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(showPanel.value))
                                throw 0;
                            return (draft.properties.splice(j, 1));
                            // @ts-ignore
                            [connected, connected, connected, isSecretProperty,];
                        } },
                    ...{ class: "catalog-remove-btn" },
                    title: "Remove property",
                    disabled: (!connected.value),
                });
                /** @type {__VLS_StyleScopedClasses['catalog-remove-btn']} */ ;
                // @ts-ignore
                [connected,];
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(showPanel.value))
                            throw 0;
                        return (draft.properties.push({ key: '', value: '' }));
                        // @ts-ignore
                        [];
                    } },
                ...{ class: "catalog-small-btn" },
                disabled: (!connected.value),
            });
            /** @type {__VLS_StyleScopedClasses['catalog-small-btn']} */ ;
            if (problems.value[i]) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                    ...{ class: "catalogs-error" },
                });
                /** @type {__VLS_StyleScopedClasses['catalogs-error']} */ ;
                (problems.value[i]);
            }
            // @ts-ignore
            [problems, problems, connected,];
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "catalogs-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['catalogs-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addCatalog) },
            ...{ class: "catalog-small-btn" },
            disabled: (!connected.value),
        });
        /** @type {__VLS_StyleScopedClasses['catalog-small-btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "catalogs-actions-right" },
        });
        /** @type {__VLS_StyleScopedClasses['catalogs-actions-right']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (reset) },
            ...{ class: "catalog-small-btn" },
            disabled: (!dirty.value || saving.value),
        });
        /** @type {__VLS_StyleScopedClasses['catalog-small-btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "catalog-save-btn" },
            disabled: (!canSave.value),
        });
        /** @type {__VLS_StyleScopedClasses['catalog-save-btn']} */ ;
        (saving.value ? 'Saving…' : 'Save');
        if (saveError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "catalogs-error" },
            });
            /** @type {__VLS_StyleScopedClasses['catalogs-error']} */ ;
            (saveError.value);
        }
    }
    // @ts-ignore
    [connected, dirty, saving, saving, canSave, saveError, saveError,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
