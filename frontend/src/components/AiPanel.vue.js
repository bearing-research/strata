/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { aiDraftProblem, draftToRequest, settingsToDraft, trimDraft, } from '../utils/aiDraft';
const { notebook, connected, updateNotebookAiAction } = useNotebook();
const showPanel = ref(false);
const draft = ref(settingsToDraft(notebook.ai));
// What the draft was made from: it is edited when it no longer gives it back.
const baseline = ref(JSON.stringify(trimDraft(draft.value)));
const saving = ref(false);
const saveError = ref(null);
function reset() {
    draft.value = settingsToDraft(notebook.ai);
    baseline.value = JSON.stringify(trimDraft(draft.value));
    saveError.value = null;
}
const dirty = computed(() => JSON.stringify(trimDraft(draft.value)) !== baseline.value);
// Settings that change under a draft nobody has touched (the notebook loading, a save
// from another tab) replace it; another notebook replaces it whatever it holds.
watch(() => JSON.stringify(notebook.ai), () => {
    if (!dirty.value)
        reset();
}, { immediate: true });
watch(() => notebook.id, reset);
const problem = computed(() => aiDraftProblem(draft.value));
const canSave = computed(() => connected.value && dirty.value && !saving.value && !problem.value);
const summary = computed(() => notebook.ai.model ?? (notebook.ai.baseUrl ? 'custom' : 'default'));
async function save() {
    saving.value = true;
    saveError.value = null;
    try {
        await updateNotebookAiAction(draftToRequest(draft.value));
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
const __VLS_dotValueBindings = () => ({
    showPanel: {},
    notebook: {},
    connected: {},
    draft: {},
    problem: {},
    dirty: {},
    canSave: {},
    saving: {},
    saveError: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, connected, draft, problem, dirty, canSave, saving, saveError } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['ai-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-note']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-copy']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-note']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-field']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-save-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-small-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['ai-save-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "ai-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['ai-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "ai-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['ai-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "ai-label" },
    });
    /** @type {__VLS_StyleScopedClasses['ai-label']} */ ;
    (__VLS_unwrap(summary, {})[0]);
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
            ...{ class: "ai-content" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "ai-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-copy']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "ai-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-copy']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        if (notebook.value.ai.apiKeySet) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "ai-note" },
            });
            /** @type {__VLS_StyleScopedClasses['ai-note']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "ai-field" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "ai-field-label" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            placeholder: "http://localhost:11434/v1",
            disabled: (!connected.value),
        });
        (draft.value.baseUrl);
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "ai-field" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "ai-field-label" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            placeholder: "llama3",
            disabled: (!connected.value),
        });
        (draft.value.model);
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "ai-field" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "ai-field-label" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-field-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            inputmode: "decimal",
            placeholder: "60",
            disabled: (!connected.value),
        });
        (draft.value.timeoutSeconds);
        if (problem.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "ai-error" },
            });
            /** @type {__VLS_StyleScopedClasses['ai-error']} */ ;
            (problem.value);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "ai-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['ai-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (reset) },
            ...{ class: "ai-small-btn" },
            disabled: (!dirty.value || saving.value),
        });
        /** @type {__VLS_StyleScopedClasses['ai-small-btn']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "ai-save-btn" },
            disabled: (!canSave.value),
        });
        /** @type {__VLS_StyleScopedClasses['ai-save-btn']} */ ;
        (saving.value ? 'Saving…' : 'Save');
        if (saveError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "ai-error" },
            });
            /** @type {__VLS_StyleScopedClasses['ai-error']} */ ;
            (saveError.value);
        }
    }
    // @ts-ignore
    [showPanel, showPanel, summary, notebook, connected, connected, connected, draft, draft, draft, problem, problem, dirty, saving, saving, canSave, saveError, saveError,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
