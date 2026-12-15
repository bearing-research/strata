/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { computed, onMounted, onUnmounted, ref } from 'vue';
import { useStrata } from '../composables/useStrata';
import { heightTracker, reportedHeight } from '../utils/htmlOutput';
const { defineProps, } = {};
const props = defineProps();
const frame = ref(null);
const height = ref(150);
const src = computed(() => useStrata().cellHtmlOutputUrl(props.notebookId, props.cellId, props.artifactUri));
const track = heightTracker();
function onMessage(event) {
    const reported = reportedHeight(event, frame.value?.contentWindow);
    const next = reported === null ? null : track(reported);
    if (next !== null)
        height.value = next;
}
onMounted(() => window.addEventListener('message', onMessage));
onUnmounted(() => window.removeEventListener('message', onMessage));
const __VLS_ctx = {
    ...{},
    ...{},
    ...{},
};
let __VLS_components;
let __VLS_intrinsics;
let __VLS_directives;
void __VLS_ctx, __VLS_components, __VLS_intrinsics, __VLS_directives;
const __VLS_template = () => {
    void {};
    __VLS_asFunctionalElement1(__VLS_intrinsics.iframe, __VLS_intrinsics.iframe)({
        ref: "frame",
        ...{ class: "output-html" },
        src: (__VLS_unwrap(src, {})[0]),
        ...{ style: ({ height: `${__VLS_unwrap(height, {})[0]}px` }) },
        sandbox: "allow-scripts allow-popups allow-downloads",
        referrerpolicy: "no-referrer",
        loading: "lazy",
        title: "Cell output",
        'data-testid': "html-output",
    });
    /** @type {__VLS_StyleScopedClasses['output-html']} */ ;
    // @ts-ignore
    [src, height,];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
