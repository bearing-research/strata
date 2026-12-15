/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { ChevronDown, ChevronRight } from '@lucide/vue';
import { computed, ref } from 'vue';
import { useNotebook } from '../stores/notebook';
import { noteHeading, notePreview } from '../utils/notePreview';
const { orderedCells } = useNotebook();
function cardFor(cell) {
    // Title: ``# name`` annotation, then the first heading, then the cell ID prefix.
    const annotationName = cell.annotations?.name ?? null;
    const headingName = noteHeading(cell.source);
    const title = annotationName || headingName || cell.id.slice(0, 8);
    const preview = notePreview(cell.source) || '(empty)';
    return { id: cell.id, title, preview };
}
const noteCards = computed(() => orderedCells.value.filter((c) => c.language === 'markdown').map(cardFor));
const collapsed = ref(false);
function scrollToCell(cellId) {
    // Queried directly, like DagView: the editor list is a sibling tree.
    const el = document.querySelector(`[data-testid="notebook-cell"][data-cell-id="${cellId}"]`);
    if (el) {
        el.scrollIntoView({ behavior: 'smooth', block: 'center' });
        el.classList.add('dag-jump-highlight');
        setTimeout(() => el.classList.remove('dag-jump-highlight'), 1500);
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
const __VLS_dotValueBindings = () => ({
    collapsed: {},
    noteCards: {},
});
const __VLS_template = () => {
    const { collapsed, noteCards } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['notes-panel']} */ ;
    /** @type {__VLS_StyleScopedClasses['notes-panel-header']} */ ;
    /** @type {__VLS_StyleScopedClasses['notes-panel']} */ ;
    /** @type {__VLS_StyleScopedClasses['collapsed']} */ ;
    /** @type {__VLS_StyleScopedClasses['notes-panel-title']} */ ;
    /** @type {__VLS_StyleScopedClasses['notes-panel']} */ ;
    /** @type {__VLS_StyleScopedClasses['collapsed']} */ ;
    /** @type {__VLS_StyleScopedClasses['notes-panel-count']} */ ;
    /** @type {__VLS_StyleScopedClasses['note-card']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.aside, __VLS_intrinsics.aside)({
        ...{ class: "notes-panel" },
        ...{ class: ({ collapsed: collapsed.value }) },
        'data-testid': "notes-panel",
    });
    /** @type {__VLS_StyleScopedClasses['notes-panel']} */ ;
    /** @type {__VLS_StyleScopedClasses['collapsed']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.header, __VLS_intrinsics.header)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (collapsed.value = !collapsed.value);
                // @ts-ignore
                [collapsed, collapsed, collapsed,];
            } },
        ...{ class: "notes-panel-header" },
    });
    /** @type {__VLS_StyleScopedClasses['notes-panel-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "notes-panel-title" },
    });
    /** @type {__VLS_StyleScopedClasses['notes-panel-title']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "notes-panel-count" },
    });
    /** @type {__VLS_StyleScopedClasses['notes-panel-count']} */ ;
    (noteCards.value.length);
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
        ...{ class: "notes-panel-chevron" },
    });
    /** @type {__VLS_StyleScopedClasses['notes-panel-chevron']} */ ;
    if (collapsed.value) {
        let __VLS_0;
        /** @ts-ignore @type { | typeof ChevronRight} */
        ChevronRight;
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
    if (!collapsed.value) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "notes-panel-body" },
        });
        /** @type {__VLS_StyleScopedClasses['notes-panel-body']} */ ;
        if (noteCards.value.length === 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "notes-panel-empty" },
            });
            /** @type {__VLS_StyleScopedClasses['notes-panel-empty']} */ ;
        }
        const __VLS_10 = __VLS_tryAsConstant((noteCards.value));
        for (const [card] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
                ...{ onClick: (...[$event]) => {
                        void $event;
                        if (!(!collapsed.value))
                            throw 0;
                        return (scrollToCell(card.id));
                        // @ts-ignore
                        [collapsed, collapsed, noteCards, noteCards, noteCards,];
                    } },
                key: (card.id),
                ...{ class: "note-card" },
                type: "button",
                title: (card.preview),
            });
            /** @type {__VLS_StyleScopedClasses['note-card']} */ ;
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "note-card-title" },
            });
            /** @type {__VLS_StyleScopedClasses['note-card-title']} */ ;
            (card.title);
            __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
                ...{ class: "note-card-preview" },
            });
            /** @type {__VLS_StyleScopedClasses['note-card-preview']} */ ;
            (card.preview);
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
