/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Cpu, RotateCw, Zap } from '@lucide/vue';
import { onMounted } from 'vue';
import { useNotebook } from '../stores/notebook';
const { profilingSummary, requestProfilingSummary } = useNotebook();
onMounted(() => {
    requestProfilingSummary();
});
function formatMs(ms) {
    if (ms < 1000)
        return `${ms}ms`;
    return `${(ms / 1000).toFixed(1)}s`;
}
function formatBytes(bytes) {
    if (bytes === 0)
        return '0 B';
    if (bytes < 1024)
        return `${bytes} B`;
    if (bytes < 1024 * 1024)
        return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}
function refresh() {
    requestProfilingSummary();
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
    profilingSummary: {},
});
const __VLS_template = () => {
    const { profilingSummary } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['refresh-btn']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "profiling-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['profiling-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "profiling-header" },
    });
    /** @type {__VLS_StyleScopedClasses['profiling-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (refresh) },
        ...{ class: "refresh-btn" },
        title: "Refresh",
        'aria-label': "Refresh",
    });
    /** @type {__VLS_StyleScopedClasses['refresh-btn']} */ ;
    let __VLS_0;
    /** @ts-ignore @type { | typeof RotateCw} */
    RotateCw;
    // @ts-ignore
    const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
    const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    if (profilingSummary.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "profiling-body" },
        });
        /** @type {__VLS_StyleScopedClasses['profiling-body']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "profiling-stats" },
        });
        /** @type {__VLS_StyleScopedClasses['profiling-stats']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-row" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (formatMs(profilingSummary.value.totalExecutionMs));
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-row" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value cache-savings" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        /** @type {__VLS_StyleScopedClasses['cache-savings']} */ ;
        (profilingSummary.value.cacheSavingsMs
            ? `~${formatMs(profilingSummary.value.cacheSavingsMs)}`
            : '-');
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-detail" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-detail']} */ ;
        (profilingSummary.value.cacheHits);
        if (profilingSummary.value.teamCacheHits > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "stat-row" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-label" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-value cache-savings" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
            /** @type {__VLS_StyleScopedClasses['cache-savings']} */ ;
            (formatMs(profilingSummary.value.teamCacheSavingsMs));
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-detail" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-detail']} */ ;
            (profilingSummary.value.teamCacheHits);
            (profilingSummary.value.teamCacheHits === 1 ? 'hit' : 'hits');
            (profilingSummary.value.teamContributors.length
                ? ', ' + profilingSummary.value.teamContributors.join(', ')
                : '');
        }
        if (profilingSummary.value.teamPromotions.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "stat-row" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-label" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-value" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
            (profilingSummary.value.teamPromotions.join(', '));
        }
        if (profilingSummary.value.totalArtifactBytes > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "stat-row" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-label" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "stat-value" },
            });
            /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
            (formatBytes(profilingSummary.value.totalArtifactBytes));
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "stat-row" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-row']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-label" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-label']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "stat-value" },
        });
        /** @type {__VLS_StyleScopedClasses['stat-value']} */ ;
        (profilingSummary.value.cacheHits);
        (profilingSummary.value.cacheMisses);
        if (profilingSummary.value.cellProfiles.length) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "cell-profiles" },
            });
            /** @type {__VLS_StyleScopedClasses['cell-profiles']} */ ;
            const __VLS_5 = __VLS_tryAsConstant((profilingSummary.value.cellProfiles));
            for (const [cp] of __VLS_vFor(__VLS_nonNull(__VLS_5))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                    key: (cp.cellId),
                    ...{ class: "cell-profile-row" },
                });
                /** @type {__VLS_StyleScopedClasses['cell-profile-row']} */ ;
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "cp-name" },
                    title: (cp.cellId),
                });
                /** @type {__VLS_StyleScopedClasses['cp-name']} */ ;
                (cp.cellName);
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "cp-status" },
                    ...{ class: (`cp-${cp.status}`) },
                });
                /** @type {__VLS_StyleScopedClasses['cp-status']} */ ;
                if (cp.cacheHit) {
                    let __VLS_6;
                    /** @ts-ignore @type { | typeof Zap} */
                    Zap;
                    // @ts-ignore
                    const __VLS_7 = __VLS_asFunctionalComponent1(__VLS_6, new {}({}));
                    const __VLS_8 = __VLS_7({}, ...__VLS_functionalComponentArgsRest(__VLS_7));
                }
                else {
                    let __VLS_11;
                    /** @ts-ignore @type { | typeof Cpu} */
                    Cpu;
                    // @ts-ignore
                    const __VLS_12 = __VLS_asFunctionalComponent1(__VLS_11, new {}({}));
                    const __VLS_13 = __VLS_12({}, ...__VLS_functionalComponentArgsRest(__VLS_12));
                }
                __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                    ...{ class: "cp-duration" },
                });
                /** @type {__VLS_StyleScopedClasses['cp-duration']} */ ;
                (cp.durationMs ? formatMs(cp.durationMs) : '-');
                // @ts-ignore
                [profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary, profilingSummary,];
            }
        }
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "profiling-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['profiling-empty']} */ ;
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({});
export default {};
