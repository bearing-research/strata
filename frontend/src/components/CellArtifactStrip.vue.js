/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ArrowUpFromLine, ChevronDown, GitFork, Hexagon, Star } from '@lucide/vue';
import { computed, ref, watch } from 'vue';
import { useNotebook } from '../stores/notebook';
import { promotableOutputs } from '../utils/artifactRef';
const { defineProps, } = {};
const props = defineProps();
const { registryEnabled, registryArtifactsByCell, registryNames, setAliasAction, promoteToTeamAction, teamStoreConfigured, cellMap, pushToast, openLineageAction, } = useNotebook();
// A cell's published artifacts joined to the registry summary for alias chips.
const rows = computed(() => {
    const published = registryArtifactsByCell.value[props.cellId] || [];
    const aliasesByName = {};
    for (const n of registryNames.value)
        aliasesByName[n.name] = n.aliases;
    const out = [];
    for (const art of published) {
        for (const name of art.names) {
            out.push({
                key: `${name}:${art.artifact_id}:${art.version}`,
                name,
                artifactId: art.artifact_id,
                version: art.version,
                aliases: aliasesByName[name] || {},
                tags: Object.fromEntries(Object.entries(art.tags).filter(([k]) => !k.startsWith('nb_'))),
            });
        }
    }
    return out;
});
const openMenu = ref(null);
const busy = ref(null);
async function promote(row, alias) {
    openMenu.value = null;
    busy.value = row.key;
    try {
        const result = await setAliasAction(row.name, alias, row.artifactId, row.version);
        if (result.status === 'pending')
            pushToast(`${alias} change pending approval`, 'info');
        else if (result.status === 'unchanged')
            pushToast(`${row.name} → ${alias} (no change)`, 'info');
        else
            pushToast(`${row.name} → ${alias}`, 'success');
    }
    catch (err) {
        pushToast(err instanceof Error ? err.message : `Failed to set ${alias}`, 'error');
    }
    finally {
        busy.value = null;
    }
}
// Any stored output can be promoted, not only put(name=...) results. Needs a
// team store; promotableOutputs drops outdated variables.
const shareable = computed(() => {
    if (!teamStoreConfigured.value)
        return {};
    return promotableOutputs(cellMap.value.get(props.cellId));
});
const shareVariables = computed(() => Object.keys(shareable.value).sort());
const sharing = ref(false);
const shareVariable = ref('');
const shareName = ref('');
// Until a name is typed it follows the chosen output, so switching from
// `model` to `scaler` can't promote the scaler as "model".
const shareNameEdited = ref(false);
const shareBusy = ref(false);
function openShare() {
    sharing.value = true;
    if (!shareVariables.value.includes(shareVariable.value)) {
        shareVariable.value = shareVariables.value[0] || '';
    }
    shareNameEdited.value = false;
    shareName.value = shareVariable.value;
}
watch(shareVariable, (variable) => {
    if (!shareNameEdited.value)
        shareName.value = variable;
});
async function share() {
    const uri = shareable.value[shareVariable.value];
    const name = shareName.value.trim();
    if (!uri || !name)
        return;
    shareBusy.value = true;
    try {
        const result = await promoteToTeamAction(props.cellId, uri, name);
        const carried = result.copied === 1 ? '1 artifact' : `${result.copied} artifacts`;
        pushToast(`${result.name} in the team store (${carried} copied)`, 'success');
        sharing.value = false;
    }
    catch (err) {
        pushToast(err instanceof Error ? err.message : `Failed to promote ${name}`, 'error');
    }
    finally {
        shareBusy.value = false;
    }
}
function tagList(tags) {
    return Object.entries(tags)
        .map(([k, v]) => `${k}=${v}`)
        .join('  ');
}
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
    registryEnabled: {},
    rows: {},
    shareVariables: {},
    openMenu: {},
    busy: {},
    sharing: {},
    shareNameEdited: {},
    shareBusy: {},
    shareName: {},
});
const __VLS_template = () => {
    const { registryEnabled, rows, shareVariables, openMenu, busy, sharing, shareNameEdited, shareBusy, shareName } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['chip']} */ ;
    /** @type {__VLS_StyleScopedClasses['promote-btn']} */ ;
    /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
    /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
    /** @type {__VLS_StyleScopedClasses['share-open']} */ ;
    /** @type {__VLS_StyleScopedClasses['lineage-btn']} */ ;
    if (registryEnabled.value && (rows.value.length || shareVariables.value.length)) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "cell-artifact-strip" },
        });
        /** @type {__VLS_StyleScopedClasses['cell-artifact-strip']} */ ;
        const __VLS_0 = __VLS_tryAsConstant((rows.value));
        for (const [row] of __VLS_vFor(__VLS_nonNull(__VLS_0))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                key: (row.key),
                ...{ class: "strip-row" },
            });
            /** @type {__VLS_StyleScopedClasses['strip-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "glyph" },
            });
            /** @type {__VLS_StyleScopedClasses['glyph']} */ ;
            let __VLS_1;
            /** @ts-ignore @type { | typeof Hexagon} */
            Hexagon;
            // @ts-ignore
            const __VLS_2 = __VLS_asFunctionalComponent1(__VLS_1, new {}({}));
            const __VLS_3 = __VLS_2({}, ...__VLS_functionalComponentArgsRest(__VLS_2));
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "name" },
            });
            /** @type {__VLS_StyleScopedClasses['name']} */ ;
            (row.name);
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "ver" },
            });
            /** @type {__VLS_StyleScopedClasses['ver']} */ ;
            (row.version);
            const __VLS_6 = __VLS_tryAsConstant((row.aliases));
            for (const [ver, alias] of __VLS_vFor(__VLS_nonNull(__VLS_6))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    key: (alias),
                    ...{ class: "chip" },
                    ...{ class: ({ champ: alias === 'champion' }) },
                });
                /** @type {__VLS_StyleScopedClasses['chip']} */ ;
                /** @type {__VLS_StyleScopedClasses['champ']} */ ;
                if (alias === 'champion') {
                    let __VLS_7;
                    /** @ts-ignore @type { | typeof Star} */
                    Star;
                    // @ts-ignore
                    const __VLS_8 = __VLS_asFunctionalComponent1(__VLS_7, new {}({
                        // @ts-ignore
                        fill: "currentColor",
                    }));
                    const __VLS_9 = __VLS_8({
                        fill: "currentColor",
                    }, ...__VLS_functionalComponentArgsRest(__VLS_8));
                }
                (alias);
                (ver);
                // @ts-ignore
                [registryEnabled, rows, rows, shareVariables,];
            }
            if (tagList(row.tags)) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "tags" },
                });
                /** @type {__VLS_StyleScopedClasses['tags']} */ ;
                (tagList(row.tags));
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "spacer" },
            });
            /** @type {__VLS_StyleScopedClasses['spacer']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "promote-wrap" },
            });
            /** @type {__VLS_StyleScopedClasses['promote-wrap']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                            throw 0;
                        return (openMenu.value = openMenu.value === row.key ? null : row.key);
                        // @ts-ignore
                        [openMenu, openMenu,];
                    } },
                ...{ class: "promote-btn" },
                disabled: (busy.value === row.key),
            });
            /** @type {__VLS_StyleScopedClasses['promote-btn']} */ ;
            let __VLS_12;
            /** @ts-ignore @type { | typeof ChevronDown} */
            ChevronDown;
            // @ts-ignore
            const __VLS_13 = __VLS_asFunctionalComponent1(__VLS_12, new {}({}));
            const __VLS_14 = __VLS_13({}, ...__VLS_functionalComponentArgsRest(__VLS_13));
            if (openMenu.value === row.key) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    ...{ class: "promote-menu" },
                });
                /** @type {__VLS_StyleScopedClasses['promote-menu']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                                throw 0;
                            if (!(openMenu.value === row.key))
                                throw 0;
                            return (promote(row, 'champion'));
                            // @ts-ignore
                            [openMenu, busy,];
                        } },
                });
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                                throw 0;
                            if (!(openMenu.value === row.key))
                                throw 0;
                            return (promote(row, 'candidate'));
                            // @ts-ignore
                            [];
                        } },
                });
            }
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                            throw 0;
                        return (__VLS_unwrap(openLineageAction, {})[0](row.artifactId, row.version, row.name));
                        // @ts-ignore
                        [openLineageAction,];
                    } },
                ...{ class: "lineage-btn" },
                title: "View lineage",
                'aria-label': "View lineage",
            });
            /** @type {__VLS_StyleScopedClasses['lineage-btn']} */ ;
            let __VLS_17;
            /** @ts-ignore @type { | typeof GitFork} */
            GitFork;
            // @ts-ignore
            const __VLS_18 = __VLS_asFunctionalComponent1(__VLS_17, new {}({}));
            const __VLS_19 = __VLS_18({}, ...__VLS_functionalComponentArgsRest(__VLS_18));
            // @ts-ignore
            [];
        }
        if (shareVariables.value.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "strip-row share-row" },
            });
            /** @type {__VLS_StyleScopedClasses['strip-row']} */ ;
            /** @type {__VLS_StyleScopedClasses['share-row']} */ ;
            if (sharing.value) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "glyph" },
                });
                /** @type {__VLS_StyleScopedClasses['glyph']} */ ;
                let __VLS_22;
                /** @ts-ignore @type { | typeof ArrowUpFromLine} */
                ArrowUpFromLine;
                // @ts-ignore
                const __VLS_23 = __VLS_asFunctionalComponent1(__VLS_22, new {}({}));
                const __VLS_24 = __VLS_23({}, ...__VLS_functionalComponentArgsRest(__VLS_23));
                if (shareVariables.value.length > 1) {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
                        value: (__VLS_unwrap(shareVariable, {})[0]),
                        ...{ class: "share-input" },
                        'aria-label': "Output to promote",
                    });
                    /** @type {__VLS_StyleScopedClasses['share-input']} */ ;
                    const __VLS_27 = __VLS_tryAsConstant((shareVariables.value));
                    for (const [v] of __VLS_vFor(__VLS_nonNull(__VLS_27))) {
                        __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                            key: (v),
                            value: (v),
                        });
                        (v);
                        // @ts-ignore
                        [shareVariables, shareVariables, shareVariables, sharing, shareVariable,];
                    }
                }
                else {
                    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                        ...{ class: "name" },
                    });
                    /** @type {__VLS_StyleScopedClasses['name']} */ ;
                    (__VLS_unwrap(shareVariable, {})[0]);
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
                __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                    ...{ onInput: (...[$event]) => {
                            void $event;
                            if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                                throw 0;
                            if (!(shareVariables.value.length))
                                throw 0;
                            if (!(sharing.value))
                                throw 0;
                            return (shareNameEdited.value = true);
                            // @ts-ignore
                            [shareVariable, shareNameEdited,];
                        } },
                    ...{ onKeydown: (share) },
                    ...{ onKeydown: (...[$event]) => {
                            void $event;
                            if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                                throw 0;
                            if (!(shareVariables.value.length))
                                throw 0;
                            if (!(sharing.value))
                                throw 0;
                            return (sharing.value = false);
                            // @ts-ignore
                            [sharing,];
                        } },
                    ...{ class: "share-input share-name" },
                    placeholder: "team/name",
                    'aria-label': "Team name",
                });
                (shareName.value);
                /** @type {__VLS_StyleScopedClasses['share-input']} */ ;
                /** @type {__VLS_StyleScopedClasses['share-name']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "spacer" },
                });
                /** @type {__VLS_StyleScopedClasses['spacer']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (share) },
                    ...{ class: "promote-btn" },
                    disabled: (shareBusy.value || !shareName.value.trim()),
                });
                /** @type {__VLS_StyleScopedClasses['promote-btn']} */ ;
                (shareBusy.value ? 'Promoting…' : 'Promote');
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (...[$event]) => {
                            void $event;
                            if (!(registryEnabled.value && (rows.value.length || shareVariables.value.length)))
                                throw 0;
                            if (!(shareVariables.value.length))
                                throw 0;
                            if (!(sharing.value))
                                throw 0;
                            return (sharing.value = false);
                            // @ts-ignore
                            [sharing, shareName, shareName, shareBusy, shareBusy,];
                        } },
                    ...{ class: "promote-btn" },
                    disabled: (shareBusy.value),
                });
                /** @type {__VLS_StyleScopedClasses['promote-btn']} */ ;
            }
            else {
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "spacer" },
                });
                /** @type {__VLS_StyleScopedClasses['spacer']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                    ...{ onClick: (openShare) },
                    ...{ class: "share-open" },
                    title: "Copy this output and everything behind it to the team store, under a name",
                });
                /** @type {__VLS_StyleScopedClasses['share-open']} */ ;
                let __VLS_28;
                /** @ts-ignore @type { | typeof ArrowUpFromLine} */
                ArrowUpFromLine;
                // @ts-ignore
                const __VLS_29 = __VLS_asFunctionalComponent1(__VLS_28, new {}({}));
                const __VLS_30 = __VLS_29({}, ...__VLS_functionalComponentArgsRest(__VLS_29));
            }
        }
    }
    // @ts-ignore
    [shareBusy,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
