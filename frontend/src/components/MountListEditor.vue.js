/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { X } from '@lucide/vue';
import { ref, watch } from 'vue';
const { defineProps, defineEmits, withDefaults, } = {};
const props = withDefaults(defineProps(), {
    title: 'Mounts',
    compact: false,
    readOnly: false,
    showPin: true,
});
const emit = defineEmits();
const draft = ref([]);
let nextDraftMountKey = 0;
function newDraftMount(mount) {
    return {
        name: mount?.name ?? '',
        uri: mount?.uri ?? '',
        mode: mount?.mode ?? 'ro',
        pin: mount?.pin ?? null,
        _key: `mount-${nextDraftMountKey++}`,
    };
}
function cloneMounts(mounts) {
    return mounts.map((mount) => newDraftMount(mount));
}
watch(() => props.mounts, (mounts) => {
    draft.value = cloneMounts(mounts);
}, { immediate: true, deep: true });
function addMount() {
    draft.value.push(newDraftMount());
}
function removeMount(index) {
    draft.value.splice(index, 1);
}
function save() {
    emit('save', draft.value
        .map((mount) => ({
        name: mount.name.trim(),
        uri: mount.uri.trim(),
        mode: mount.mode,
        pin: mount.pin?.trim() || null,
    }))
        .filter((mount) => mount.name && mount.uri));
}
const __VLS_defaults = {
    title: 'Mounts',
    compact: false,
    readOnly: false,
    showPin: true,
};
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
const __VLS_dotValueBindings = () => ({
    draft: {},
});
const __VLS_template = () => {
    const { draft } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['mount-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-add']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-save']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-remove']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-remove']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-name']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-uri']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-mode']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-pin']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-input']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-mode']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-mode']} */ ;
    /** @type {__VLS_StyleScopedClasses['mount-remove']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "mount-editor" },
        ...{ class: ({ compact: __VLS_ctx.compact }) },
    });
    /** @type {__VLS_StyleScopedClasses['mount-editor']} */ ;
    /** @type {__VLS_StyleScopedClasses['compact']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "mount-editor-header" },
    });
    /** @type {__VLS_StyleScopedClasses['mount-editor-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "mount-editor-title" },
    });
    /** @type {__VLS_StyleScopedClasses['mount-editor-title']} */ ;
    (__VLS_ctx.title);
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (addMount) },
            ...{ class: "mount-add" },
        });
        /** @type {__VLS_StyleScopedClasses['mount-add']} */ ;
    }
    if (draft.value.length === 0) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "mount-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['mount-empty']} */ ;
        (__VLS_ctx.readOnly ? 'No source annotations' : 'No mounts configured');
    }
    const __VLS_0 = __VLS_tryAsConstant((draft.value));
    for (const [mount, index] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (mount._key),
            ...{ class: "mount-row" },
            ...{ class: ({ 'mount-row-no-pin': !__VLS_ctx.showPin }) },
        });
        /** @type {__VLS_StyleScopedClasses['mount-row']} */ ;
        /** @type {__VLS_StyleScopedClasses['mount-row-no-pin']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            value: (mount.name),
            ...{ class: "mount-input mount-name" },
            type: "text",
            placeholder: "name",
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['mount-input']} */ ;
        /** @type {__VLS_StyleScopedClasses['mount-name']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
            value: (mount.uri),
            ...{ class: "mount-input mount-uri" },
            type: "text",
            placeholder: "file:///... or s3://...",
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['mount-input']} */ ;
        /** @type {__VLS_StyleScopedClasses['mount-uri']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
            value: (mount.mode),
            ...{ class: "mount-input mount-mode" },
            disabled: (__VLS_ctx.readOnly),
        });
        /** @type {__VLS_StyleScopedClasses['mount-input']} */ ;
        /** @type {__VLS_StyleScopedClasses['mount-mode']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            value: "ro",
        });
        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
            value: "rw",
        });
        if (__VLS_ctx.showPin) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                value: (mount.pin),
                ...{ class: "mount-input mount-pin" },
                type: "text",
                placeholder: "pin (optional)",
                disabled: (__VLS_ctx.readOnly),
            });
            /** @type {__VLS_StyleScopedClasses['mount-input']} */ ;
            /** @type {__VLS_StyleScopedClasses['mount-pin']} */ ;
        }
        if (!__VLS_ctx.readOnly) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(!__VLS_ctx.readOnly))
                            throw 0;
                        return (removeMount(index));
                        // @ts-ignore
                        [compact, title, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, readOnly, draft, draft, showPin, showPin,];
                    } },
                ...{ class: "mount-remove" },
                'aria-label': "Remove mount",
            });
            /** @type {__VLS_StyleScopedClasses['mount-remove']} */ ;
            let __VLS_1;
            /** @ts-ignore @type { | typeof X} */
            X;
            // @ts-ignore
            const __VLS_2 = __VLS_asFunctionalComponent1(__VLS_1, new {}({}));
            const __VLS_3 = __VLS_2({}, ...__VLS_functionalComponentArgsRest(__VLS_2));
        }
        // @ts-ignore
        [];
    }
    if (!__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "mount-actions" },
        });
        /** @type {__VLS_StyleScopedClasses['mount-actions']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (save) },
            ...{ class: "mount-save" },
        });
        /** @type {__VLS_StyleScopedClasses['mount-save']} */ ;
    }
    // @ts-ignore
    [readOnly,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
