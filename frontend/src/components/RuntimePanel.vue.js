/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronUp } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import EnvVarsEditor from './EnvVarsEditor.vue';
import TimeoutConfigEditor from './TimeoutConfigEditor.vue';
const { notebook, connected, updateNotebookTimeoutAction, updateNotebookEnvAction, refreshSecretManagerAction, updateNotebookSecretManagerConfigAction, } = useNotebook();
const showPanel = ref(false);
const refreshing = ref(false);
const savingSecretsConfig = ref(false);
const secretManagerConfigError = ref(null);
const envCount = computed(() => Object.keys(notebook.env).length);
const timeoutLabel = computed(() => (notebook.timeout == null ? 'default' : `${notebook.timeout}s`));
// Local copy of notebook.secretManagerConfig until Save; a new backend config
// resets it.
const form = ref({
    provider: '',
    project_id: '',
    environment: '',
    path: '',
    base_url: '',
});
function resetForm() {
    form.value.provider = notebook.secretManagerConfig.provider ?? '';
    form.value.project_id = notebook.secretManagerConfig.project_id ?? '';
    form.value.environment = notebook.secretManagerConfig.environment ?? '';
    form.value.path = notebook.secretManagerConfig.path ?? '';
    form.value.base_url = notebook.secretManagerConfig.base_url ?? '';
}
watch(() => notebook.secretManagerConfig, () => {
    resetForm();
}, { immediate: true, deep: true });
const secretManagerConfigured = computed(() => Object.keys(notebook.secretManagerConfig).length > 0);
const secretManagerName = computed(() => {
    if (notebook.secretManagerConfig.provider)
        return notebook.secretManagerConfig.provider;
    for (const src of Object.values(notebook.envSources)) {
        if (src && src !== 'manual')
            return src;
    }
    return null;
});
const formDirty = computed(() => form.value.provider !== (notebook.secretManagerConfig.provider ?? '') ||
    form.value.project_id !== (notebook.secretManagerConfig.project_id ?? '') ||
    form.value.environment !== (notebook.secretManagerConfig.environment ?? '') ||
    form.value.path !== (notebook.secretManagerConfig.path ?? '') ||
    form.value.base_url !== (notebook.secretManagerConfig.base_url ?? ''));
async function handleRefresh() {
    if (refreshing.value || !connected)
        return;
    refreshing.value = true;
    try {
        await refreshSecretManagerAction();
    }
    catch {
        // Fetch errors arrive in notebook.envFetchError; a throw means the POST
        // itself failed.
    }
    finally {
        refreshing.value = false;
    }
}
async function saveSecretsConfig() {
    if (savingSecretsConfig.value || !connected)
        return;
    secretManagerConfigError.value = null;
    savingSecretsConfig.value = true;
    try {
        await updateNotebookSecretManagerConfigAction({
            provider: form.value.provider || null,
            project_id: form.value.project_id || null,
            environment: form.value.environment || null,
            path: form.value.path || null,
            base_url: form.value.base_url || null,
        });
    }
    catch (e) {
        secretManagerConfigError.value = e?.message || 'Failed to save secret-manager config';
    }
    finally {
        savingSecretsConfig.value = false;
    }
}
async function disconnectSecretManager() {
    if (savingSecretsConfig.value || !connected)
        return;
    secretManagerConfigError.value = null;
    savingSecretsConfig.value = true;
    try {
        await updateNotebookSecretManagerConfigAction({});
    }
    catch (e) {
        secretManagerConfigError.value = e?.message || 'Failed to disconnect';
    }
    finally {
        savingSecretsConfig.value = false;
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
    connected: {},
    secretManagerName: {},
    secretManagerConfigured: {},
    refreshing: {},
    form: {},
    secretManagerConfigError: {},
    savingSecretsConfig: {},
    formDirty: {},
});
const __VLS_template = () => {
    const { showPanel, notebook, connected, secretManagerName, secretManagerConfigured, refreshing, form, secretManagerConfigError, savingSecretsConfig, formDirty } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['runtime-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-refresh']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-select']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-save']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-disconnect']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-save']} */ ;
    /** @type {__VLS_StyleScopedClasses['secrets-disconnect']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "runtime-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['runtime-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (showPanel.value = !showPanel.value);
                // @ts-ignore
                [showPanel, showPanel,];
            } },
        ...{ class: "runtime-toggle" },
    });
    /** @type {__VLS_StyleScopedClasses['runtime-toggle']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "runtime-label" },
    });
    /** @type {__VLS_StyleScopedClasses['runtime-label']} */ ;
    (__VLS_unwrap(timeoutLabel, {})[0]);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "runtime-label" },
    });
    /** @type {__VLS_StyleScopedClasses['runtime-label']} */ ;
    (__VLS_unwrap(envCount, {})[0]);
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
            ...{ class: "runtime-content" },
        });
        /** @type {__VLS_StyleScopedClasses['runtime-content']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "runtime-copy" },
        });
        /** @type {__VLS_StyleScopedClasses['runtime-copy']} */ ;
        const __VLS_10 = TimeoutConfigEditor;
        // @ts-ignore
        const __VLS_11 = __VLS_asFunctionalComponent1(__VLS_10, new {}({
            // @ts-ignore
            ...{ 'onSave': {} },
            // @ts-ignore
            timeout: (notebook.value.timeout),
            // @ts-ignore
            title: "Notebook Default Timeout",
            // @ts-ignore
            readOnly: (!connected.value),
        }));
        const __VLS_12 = __VLS_11({
            ...{ 'onSave': {} },
            timeout: (notebook.value.timeout),
            title: "Notebook Default Timeout",
            readOnly: (!connected.value),
        }, ...__VLS_functionalComponentArgsRest(__VLS_11));
        let __VLS_15;
        const __VLS_16 = {
            /** @type {typeof __VLS_15.save} */
            onSave: (__VLS_unwrap(updateNotebookTimeoutAction, {})[0]),
        };
        void __VLS_16;
        var __VLS_13;
        var __VLS_14;
        const __VLS_17 = EnvVarsEditor;
        // @ts-ignore
        const __VLS_18 = __VLS_asFunctionalComponent1(__VLS_17, new {}({
            // @ts-ignore
            ...{ 'onSave': {} },
            // @ts-ignore
            env: (notebook.value.env),
            // @ts-ignore
            envSources: (notebook.value.envSources),
            // @ts-ignore
            title: "Notebook Default Env",
            // @ts-ignore
            readOnly: (!connected.value),
        }));
        const __VLS_19 = __VLS_18({
            ...{ 'onSave': {} },
            env: (notebook.value.env),
            envSources: (notebook.value.envSources),
            title: "Notebook Default Env",
            readOnly: (!connected.value),
        }, ...__VLS_functionalComponentArgsRest(__VLS_18));
        let __VLS_22;
        const __VLS_23 = {
            /** @type {typeof __VLS_22.save} */
            onSave: (__VLS_unwrap(updateNotebookEnvAction, {})[0]),
        };
        void __VLS_23;
        var __VLS_20;
        var __VLS_21;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "secrets-panel" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-panel']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "secrets-header" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "secrets-title" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-title']} */ ;
        if (secretManagerName.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "secrets-provider" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-provider']} */ ;
            (secretManagerName.value);
        }
        if (secretManagerConfigured.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (handleRefresh) },
                ...{ class: "secrets-refresh" },
                disabled: (refreshing.value || !connected.value),
            });
            /** @type {__VLS_StyleScopedClasses['secrets-refresh']} */ ;
            (refreshing.value ? 'Refreshing…' : 'Refresh');
        }
        if (notebook.value.envFetchError) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "secrets-error" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-error']} */ ;
            (notebook.value.envFetchError);
        }
        else if (notebook.value.envFetchedAt && secretManagerConfigured.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "secrets-meta" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-meta']} */ ;
            (notebook.value.envFetchedAt);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "secrets-form" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-form']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "secrets-field" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-field']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "secrets-field-label" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-field-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (form.value.provider),
            ...{ class: "secrets-select" },
            disabled: (!connected.value || savingSecretsConfig.value),
        });
        /** @type {__VLS_StyleScopedClasses['secrets-select']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            value: "",
        });
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            value: "infisical",
        });
        if (form.value.provider) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "secrets-field" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "secrets-field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ class: "secrets-input" },
                placeholder: "your-project-id",
                disabled: (!connected.value || savingSecretsConfig.value),
            });
            (form.value.project_id);
            /** @type {__VLS_StyleScopedClasses['secrets-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "secrets-row" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "secrets-field" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "secrets-field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ class: "secrets-input" },
                placeholder: "dev",
                disabled: (!connected.value || savingSecretsConfig.value),
            });
            (form.value.environment);
            /** @type {__VLS_StyleScopedClasses['secrets-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "secrets-field" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "secrets-field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ class: "secrets-input" },
                placeholder: "/",
                disabled: (!connected.value || savingSecretsConfig.value),
            });
            (form.value.path);
            /** @type {__VLS_StyleScopedClasses['secrets-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "secrets-field" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "secrets-field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ class: "secrets-input" },
                placeholder: "https://app.infisical.com",
                disabled: (!connected.value || savingSecretsConfig.value),
            });
            (form.value.base_url);
            /** @type {__VLS_StyleScopedClasses['secrets-input']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "secrets-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        }
        if (secretManagerConfigError.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "secrets-error" },
            });
            /** @type {__VLS_StyleScopedClasses['secrets-error']} */ ;
            (secretManagerConfigError.value);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "secrets-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['secrets-actions']} */ ;
        if (secretManagerConfigured.value) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (disconnectSecretManager) },
                ...{ class: "secrets-disconnect" },
                disabled: (savingSecretsConfig.value || !connected.value),
            });
            /** @type {__VLS_StyleScopedClasses['secrets-disconnect']} */ ;
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (saveSecretsConfig) },
            ...{ class: "secrets-save" },
            disabled: (!formDirty.value || savingSecretsConfig.value || !connected.value),
        });
        /** @type {__VLS_StyleScopedClasses['secrets-save']} */ ;
        (savingSecretsConfig.value ? 'Saving…' : 'Save');
    }
    // @ts-ignore
    [showPanel, showPanel, timeoutLabel, envCount, notebook, notebook, notebook, notebook, notebook, notebook, notebook, connected, connected, connected, connected, connected, connected, connected, connected, connected, connected, updateNotebookTimeoutAction, updateNotebookEnvAction, secretManagerName, secretManagerName, secretManagerConfigured, secretManagerConfigured, secretManagerConfigured, refreshing, refreshing, form, form, form, form, form, form, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, savingSecretsConfig, secretManagerConfigError, secretManagerConfigError, formDirty,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
