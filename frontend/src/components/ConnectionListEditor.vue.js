/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { computed, ref, watch } from 'vue';
import { connectionExtras } from '../utils/connectionExtras';
import { mountChoices, toggled } from '../utils/connectionLake';
const { defineProps, defineEmits, withDefaults, } = {};
const props = withDefaults(defineProps(), { readOnly: false, mountNames: () => [], catalogNames: () => [] });
const emit = defineEmits();
// Anything else on a ConnectionSpec round-trips via ``extras``.
const KNOWN_TOP_LEVEL_KEYS = new Set([
    'name',
    'driver',
    'path',
    'uri',
    'auth',
    'role',
    'search_path',
    'account',
    'warehouse',
    'database',
    'schema',
    'write_role',
    'project_id',
    'dataset_id',
    'credentials_path',
    'write_credentials_path',
    'catalog',
    'mounts',
]);
const DRIVER_OPTIONS = [
    { value: 'duckdb', label: 'DuckDB' },
    { value: 'sqlite', label: 'SQLite' },
    { value: 'postgresql', label: 'PostgreSQL' },
    { value: 'snowflake', label: 'Snowflake' },
    { value: 'bigquery', label: 'BigQuery' },
];
const KNOWN_DRIVERS = new Set(DRIVER_OPTIONS.map((o) => o.value));
const draft = ref([]);
let nextKey = 0;
const saving = ref(false);
const saveError = ref(null);
const validationErrors = ref({});
function toDraft(spec) {
    const auth = (spec?.auth ?? {});
    const { user: authUser = '', password: authPassword = '', ...extraAuth } = auth;
    const extras = spec ? connectionExtras(spec, KNOWN_TOP_LEVEL_KEYS) : {};
    const specAny = (spec ?? {});
    return {
        _key: `conn-${nextKey++}`,
        name: spec?.name ?? '',
        driver: spec?.driver ?? 'sqlite',
        path: typeof spec?.path === 'string' ? spec.path : '',
        catalog: typeof specAny.catalog === 'string' ? specAny.catalog : '',
        mounts: Array.isArray(specAny.mounts) ? specAny.mounts.map(String) : [],
        uri: typeof spec?.uri === 'string' ? spec.uri : '',
        authUser,
        authPassword,
        role: typeof spec?.role === 'string' ? spec.role : '',
        searchPath: typeof spec?.search_path === 'string' ? spec.search_path : '',
        account: typeof specAny.account === 'string' ? specAny.account : '',
        warehouse: typeof specAny.warehouse === 'string' ? specAny.warehouse : '',
        database: typeof specAny.database === 'string' ? specAny.database : '',
        schema: typeof specAny.schema === 'string' ? specAny.schema : '',
        writeRole: typeof specAny.write_role === 'string' ? specAny.write_role : '',
        projectId: typeof specAny.project_id === 'string' ? specAny.project_id : '',
        datasetId: typeof specAny.dataset_id === 'string' ? specAny.dataset_id : '',
        credentialsPath: typeof specAny.credentials_path === 'string' ? specAny.credentials_path : '',
        writeCredentialsPath: typeof specAny.write_credentials_path === 'string'
            ? specAny.write_credentials_path
            : '',
        extras,
        extraAuth,
    };
}
watch(() => props.connections, (specs) => {
    draft.value = specs.map((s) => toDraft(s));
}, { immediate: true, deep: true });
const dirty = computed(() => {
    // Cheap deep-compare via JSON; the lists are small.
    const original = JSON.stringify(props.connections.map((s) => toDraft(s)).map(stripKey));
    const current = JSON.stringify(draft.value.map(stripKey));
    return original !== current;
});
function stripKey(d) {
    const { _key: _ignored, ...rest } = d;
    return rest;
}
function addConnection() {
    draft.value.push(toDraft());
}
function removeConnection(index) {
    draft.value.splice(index, 1);
}
function validate() {
    const errors = {};
    const seenNames = new Set();
    for (const d of draft.value) {
        if (!d.name.trim()) {
            errors[d._key] = 'Connection name is required';
            continue;
        }
        if (seenNames.has(d.name)) {
            errors[d._key] = `Duplicate name: ${d.name}`;
            continue;
        }
        seenNames.add(d.name);
        if (d.driver === 'sqlite') {
            if (!d.path.trim() && !d.uri.trim()) {
                errors[d._key] = 'SQLite needs either a path or a URI';
            }
        }
        else if (d.driver === 'duckdb') {
            if (!d.path.trim()) {
                errors[d._key] = 'DuckDB needs a path (a database file, or :memory:)';
            }
        }
        else if (d.driver === 'postgresql') {
            if (!d.uri.trim()) {
                errors[d._key] = 'PostgreSQL needs a connection URI';
            }
        }
        else if (d.driver === 'snowflake') {
            if (!d.uri.trim() && !d.account.trim()) {
                errors[d._key] = 'Snowflake needs either an account identifier or a full URI';
            }
        }
        else if (d.driver === 'bigquery') {
            if (!d.projectId.trim()) {
                errors[d._key] = 'BigQuery needs a project ID';
            }
        }
    }
    validationErrors.value = errors;
    return Object.keys(errors).length === 0;
}
function toSpec(d) {
    // Start from extras so unknown fields survive; known fields overwrite.
    const spec = {
        ...d.extras,
        name: d.name.trim(),
        driver: d.driver,
    };
    // DuckDB's form edits these; another driver's keep what they were.
    if (d.catalog.trim())
        spec.catalog = d.catalog.trim();
    if (d.mounts.length)
        spec.mounts = [...d.mounts];
    if (d.driver === 'sqlite') {
        if (d.path.trim())
            spec.path = d.path.trim();
        else
            delete spec.path;
        if (d.uri.trim())
            spec.uri = d.uri.trim();
        else
            delete spec.uri;
    }
    else if (d.driver === 'duckdb') {
        if (d.path.trim())
            spec.path = d.path.trim();
        else
            delete spec.path;
    }
    else if (d.driver === 'postgresql') {
        if (d.uri.trim())
            spec.uri = d.uri.trim();
        else
            delete spec.uri;
        if (d.path.trim())
            spec.path = d.path.trim();
        else
            delete spec.path;
        const auth = { ...d.extraAuth };
        if (d.authUser.trim())
            auth.user = d.authUser.trim();
        if (d.authPassword.trim())
            auth.password = d.authPassword.trim();
        if (Object.keys(auth).length)
            spec.auth = auth;
        else
            delete spec.auth;
        if (d.role.trim())
            spec.role = d.role.trim();
        else
            delete spec.role;
        if (d.searchPath.trim())
            spec.search_path = d.searchPath.trim();
        else
            delete spec.search_path;
    }
    else if (d.driver === 'bigquery') {
        if (d.projectId.trim())
            spec.project_id = d.projectId.trim();
        else
            delete spec.project_id;
        if (d.datasetId.trim())
            spec.dataset_id = d.datasetId.trim();
        else
            delete spec.dataset_id;
        if (d.credentialsPath.trim())
            spec.credentials_path = d.credentialsPath.trim();
        else
            delete spec.credentials_path;
        if (d.writeCredentialsPath.trim())
            spec.write_credentials_path = d.writeCredentialsPath.trim();
        else
            delete spec.write_credentials_path;
    }
    else if (d.driver === 'snowflake') {
        if (d.uri.trim())
            spec.uri = d.uri.trim();
        else
            delete spec.uri;
        if (d.account.trim())
            spec.account = d.account.trim();
        else
            delete spec.account;
        if (d.warehouse.trim())
            spec.warehouse = d.warehouse.trim();
        else
            delete spec.warehouse;
        if (d.database.trim())
            spec.database = d.database.trim();
        else
            delete spec.database;
        if (d.schema.trim())
            spec.schema = d.schema.trim();
        else
            delete spec.schema;
        if (d.role.trim())
            spec.role = d.role.trim();
        else
            delete spec.role;
        if (d.writeRole.trim())
            spec.write_role = d.writeRole.trim();
        else
            delete spec.write_role;
        const auth = { ...d.extraAuth };
        if (d.authUser.trim())
            auth.user = d.authUser.trim();
        if (d.authPassword.trim())
            auth.password = d.authPassword.trim();
        if (Object.keys(auth).length)
            spec.auth = auth;
        else
            delete spec.auth;
    }
    else {
        // Unknown driver: keep the text fields, impose no Postgres-shaped auth.
        if (d.uri.trim())
            spec.uri = d.uri.trim();
        else
            delete spec.uri;
        if (d.path.trim())
            spec.path = d.path.trim();
        else
            delete spec.path;
        const auth = { ...d.extraAuth };
        if (d.authUser.trim())
            auth.user = d.authUser.trim();
        if (d.authPassword.trim())
            auth.password = d.authPassword.trim();
        if (Object.keys(auth).length)
            spec.auth = auth;
        else
            delete spec.auth;
    }
    return spec;
}
async function save() {
    if (props.readOnly)
        return;
    if (!validate())
        return;
    saving.value = true;
    saveError.value = null;
    try {
        emit('save', draft.value.map((d) => toSpec(d)));
    }
    catch (err) {
        saveError.value = err instanceof Error ? err.message : String(err);
    }
    finally {
        saving.value = false;
    }
}
function reset() {
    draft.value = props.connections.map((s) => toDraft(s));
    validationErrors.value = {};
}
function isLiteralSecret(value) {
    if (!value)
        return false;
    return !/^\$\{[A-Za-z_][A-Za-z0-9_]*\}$/.test(value);
}
function isUnknownDriver(driver) {
    return driver.length > 0 && !KNOWN_DRIVERS.has(driver);
}
function preservedExtraSummary(d) {
    const keys = [];
    for (const k of Object.keys(d.extras))
        keys.push(k);
    for (const k of Object.keys(d.extraAuth))
        keys.push(`auth.${k}`);
    return keys.join(', ');
}
const __VLS_defaults = { readOnly: false, mountNames: () => [], catalogNames: () => [] };
void __VLS_defaults;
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
    draft: {},
    validationErrors: {},
    dirty: {},
    saving: {},
    saveError: {},
});
const __VLS_template = () => {
    const { draft, validationErrors, dirty, saving, saveError } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['conn-row']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-driver-select']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-remove-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-driver-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-extras-hint']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-add-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-reset-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-save-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['conn-save-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "conn-editor" },
    });
    /** @type {__VLS_StyleScopedClasses['conn-editor']} */ ;
    if (draft.value.length === 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "conn-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['conn-empty']} */ ;
    }
    const __VLS_0 = __VLS_tryAsConstant((draft.value));
    for (const [conn, idx] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (conn._key),
            ...{ class: "conn-row" },
            ...{ class: ({ 'has-error': validationErrors.value[conn._key] }) },
        });
        /** @type {__VLS_StyleScopedClasses['conn-row']} */ ;
        /** @type {__VLS_StyleScopedClasses['has-error']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "conn-row-header" },
        });
        /** @type {__VLS_StyleScopedClasses['conn-row-header']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            ...{ class: "conn-name-input" },
            placeholder: "connection-name",
            disabled: (__VLS_ctx.readOnly),
        });
        (conn.name);
        /** @type {__VLS_StyleScopedClasses['conn-name-input']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (conn.driver),
            ...{ class: "conn-driver-select" },
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['conn-driver-select']} */ ;
        const __VLS_1 = __VLS_tryAsConstant((__VLS_unwrap(DRIVER_OPTIONS, {})[0]));
        for (const [opt] of __VLS_vFor(__VLS_nonNull(__VLS_1))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                key: (opt.value),
                value: (opt.value),
            });
            (opt.label);
            // @ts-ignore
            [draft, draft, validationErrors, readOnly, readOnly, DRIVER_OPTIONS,];
        }
        if (isUnknownDriver(conn.driver)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                value: (conn.driver),
            });
            (conn.driver);
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (removeConnection(idx));
                    // @ts-ignore
                    [];
                } },
            ...{ class: "conn-remove-btn" },
            disabled: (__VLS_ctx.readOnly),
            title: "Remove this connection",
        });
        /** @type {__VLS_StyleScopedClasses['conn-remove-btn']} */ ;
        if (isUnknownDriver(conn.driver)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-driver-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-driver-hint']} */ ;
        }
        if (Object.keys(conn.extras).length > 0 || Object.keys(conn.extraAuth).length > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-extras-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-extras-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            (preservedExtraSummary(conn));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "conn-fields" },
        });
        /** @type {__VLS_StyleScopedClasses['conn-fields']} */ ;
        if (conn.driver === 'sqlite') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.path),
                type: "text",
                placeholder: "analytics.db (relative to notebook dir)",
                disabled: (__VLS_ctx.readOnly),
            });
        }
        else if (conn.driver === 'duckdb') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.path),
                type: "text",
                placeholder: "analytics.duckdb (relative to notebook dir), or :memory:",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.catalog),
                type: "text",
                list: (`conn-catalogs-${conn._key}`),
                placeholder: "a catalog to attach, read as catalog.namespace.table",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.datalist, __VLS_intrinsics.datalist)({
                id: (`conn-catalogs-${conn._key}`),
            });
            const __VLS_2 = __VLS_tryAsConstant((__VLS_ctx.catalogNames));
            for (const [name] of __VLS_vFor(__VLS_nonNull(__VLS_2))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.option)({
                    key: (name),
                    value: (name),
                });
                // @ts-ignore
                [readOnly, readOnly, readOnly, readOnly, catalogNames,];
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            if (__VLS_unwrap(mountChoices, {})[0](__VLS_ctx.mountNames, conn.mounts).length) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "conn-mounts" },
                });
                /** @type {__VLS_StyleScopedClasses['conn-mounts']} */ ;
                const __VLS_3 = __VLS_tryAsConstant((__VLS_unwrap(mountChoices, {})[0](__VLS_ctx.mountNames, conn.mounts)));
                for (const [name] of __VLS_vFor(__VLS_nonNull(__VLS_3))) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                        key: (name),
                        ...{ class: "conn-mount" },
                    });
                    /** @type {__VLS_StyleScopedClasses['conn-mount']} */ ;
                    __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                        ...{ onChange: (...[$event]) => {
                                void $event;
                                if (!!(conn.driver === 'sqlite'))
                                    throw 0;
                                if (!(conn.driver === 'duckdb'))
                                    throw 0;
                                if (!(__VLS_unwrap(mountChoices, {})[0](__VLS_ctx.mountNames, conn.mounts).length))
                                    throw 0;
                                return (conn.mounts = __VLS_unwrap(toggled, {})[0](conn.mounts, name));
                                // @ts-ignore
                                [mountChoices, mountChoices, mountNames, mountNames, toggled,];
                            } },
                        type: "checkbox",
                        checked: (conn.mounts.includes(name)),
                        disabled: (__VLS_ctx.readOnly),
                    });
                    __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
                    (name);
                    // @ts-ignore
                    [readOnly,];
                }
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                    ...{ class: "conn-secret-hint" },
                });
                /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-secret-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
        }
        else if (conn.driver === 'postgresql') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.uri),
                type: "text",
                placeholder: "postgresql://host:5432/dbname",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.authUser),
                type: "text",
                placeholder: "${PGUSER}",
                disabled: (__VLS_ctx.readOnly),
                ...{ class: ({ 'literal-secret': isLiteralSecret(conn.authUser) }) },
            });
            /** @type {__VLS_StyleScopedClasses['literal-secret']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.authPassword),
                type: "text",
                placeholder: "${PGPASS}",
                disabled: (__VLS_ctx.readOnly),
                ...{ class: ({ 'literal-secret': isLiteralSecret(conn.authPassword) }) },
            });
            /** @type {__VLS_StyleScopedClasses['literal-secret']} */ ;
            if (isLiteralSecret(conn.authUser) || isLiteralSecret(conn.authPassword)) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                    ...{ class: "conn-secret-hint" },
                });
                /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.role),
                type: "text",
                placeholder: "reader",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.searchPath),
                type: "text",
                placeholder: "public",
                disabled: (__VLS_ctx.readOnly),
            });
        }
        else if (conn.driver === 'snowflake') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.account),
                type: "text",
                placeholder: "ACME-PROD",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.warehouse),
                type: "text",
                placeholder: "ANALYTICS_WH",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.database),
                type: "text",
                placeholder: "EVENTS",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.schema),
                type: "text",
                placeholder: "PUBLIC",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.role),
                type: "text",
                placeholder: "ANALYTICS_RO",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.writeRole),
                type: "text",
                placeholder: "ANALYTICS_RW",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.authUser),
                type: "text",
                placeholder: "${SF_USER}",
                disabled: (__VLS_ctx.readOnly),
                ...{ class: ({ 'literal-secret': isLiteralSecret(conn.authUser) }) },
            });
            /** @type {__VLS_StyleScopedClasses['literal-secret']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.authPassword),
                type: "text",
                placeholder: "${SF_PASS}",
                disabled: (__VLS_ctx.readOnly),
                ...{ class: ({ 'literal-secret': isLiteralSecret(conn.authPassword) }) },
            });
            /** @type {__VLS_StyleScopedClasses['literal-secret']} */ ;
            if (isLiteralSecret(conn.authUser) || isLiteralSecret(conn.authPassword)) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                    ...{ class: "conn-secret-hint" },
                });
                /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-secret-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.uri),
                type: "text",
                placeholder: "snowflake://reader@ACME/EVENTS?authenticator=externalbrowser",
                disabled: (__VLS_ctx.readOnly),
            });
        }
        else if (conn.driver === 'bigquery') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "conn-field-row" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.projectId),
                type: "text",
                placeholder: "acme-prod",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.datasetId),
                type: "text",
                placeholder: "events",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.credentialsPath),
                type: "text",
                placeholder: "/secrets/bq-reader.json",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.writeCredentialsPath),
                type: "text",
                placeholder: "/secrets/bq-writer.json",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-secret-hint" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-secret-hint']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
        }
        else if (isUnknownDriver(conn.driver)) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.uri),
                type: "text",
                placeholder: "driver://…",
                disabled: (__VLS_ctx.readOnly),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
                ...{ class: "conn-field" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-field']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "field-label" },
            });
            /** @type {__VLS_StyleScopedClasses['field-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (conn.path),
                type: "text",
                disabled: (__VLS_ctx.readOnly),
            });
        }
        if (validationErrors.value[conn._key]) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
                ...{ class: "conn-error" },
            });
            /** @type {__VLS_StyleScopedClasses['conn-error']} */ ;
            (validationErrors.value[conn._key]);
        }
        // @ts-ignore
        [validationErrors, validationErrors, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly,];
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "conn-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['conn-actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (addConnection) },
        ...{ class: "conn-add-btn" },
        disabled: (__VLS_ctx.readOnly),
    });
    /** @type {__VLS_StyleScopedClasses['conn-add-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "conn-actions-right" },
    });
    /** @type {__VLS_StyleScopedClasses['conn-actions-right']} */ ;
    if (dirty.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (reset) },
            ...{ class: "conn-reset-btn" },
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['conn-reset-btn']} */ ;
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (save) },
        ...{ class: "conn-save-btn" },
        disabled: (__VLS_ctx.readOnly || saving.value || !dirty.value),
    });
    /** @type {__VLS_StyleScopedClasses['conn-save-btn']} */ ;
    (saving.value ? 'Saving…' : 'Save');
    if (saveError.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.p, __VLS_intrinsics.p)({
            ...{ class: "conn-error" },
        });
        /** @type {__VLS_StyleScopedClasses['conn-error']} */ ;
        (saveError.value);
    }
    // @ts-ignore
    [readOnly, readOnly, readOnly, dirty, dirty, saving, saving, saveError, saveError,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
