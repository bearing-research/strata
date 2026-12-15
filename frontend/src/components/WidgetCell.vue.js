/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import { Zap } from '@lucide/vue';
import { computed } from 'vue';
import { useNotebook } from '../stores/notebook';
import { isLive as readLive, withLive } from '../utils/widgetLive';
const { defineProps, } = {};
const props = defineProps();
const { updateWidgetValues, updateSource, flushCellSource } = useNotebook();
const descriptors = computed(() => props.cell.widget?.descriptors ?? []);
// `# @live`: a change auto-runs cheap downstream cells (backend cost-gated). Read from
// the source as the server reads it, so the control and the source text agree.
const isLive = computed(() => readLive(props.cell.source));
function toggleLive() {
    updateSource(props.cell.id, withLive(props.cell.source, !isLive.value));
    flushCellSource(props.cell.id);
}
function currentValue(d) {
    const v = props.cell.widget?.values?.[d.name];
    return v === undefined ? d.default : v;
}
function num(value, fallback = 0) {
    return typeof value === 'number' ? value : fallback;
}
// Slider drags are debounced; discrete controls push immediately.
let timer;
function push(name, value, immediate = false) {
    clearTimeout(timer);
    const send = () => updateWidgetValues(props.cell.id, { [name]: value });
    if (immediate)
        send();
    else
        timer = setTimeout(send, 250);
}
function onSliderInput(d, e) {
    push(d.name, Number(e.target.value));
}
function onSliderCommit(d, e) {
    push(d.name, Number(e.target.value), true);
}
function onNumber(d, e) {
    push(d.name, Number(e.target.value), true);
}
function onSelect(d, e) {
    push(d.name, e.target.value, true);
}
function onText(d, e) {
    push(d.name, e.target.value);
}
function onCheckbox(d, e) {
    push(d.name, e.target.checked, true);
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
const __VLS_dotValueBindings = () => ({
    isLive: {},
    descriptors: {},
});
const __VLS_template = () => {
    const { isLive, descriptors } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['live-toggle']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-empty']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-control']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-control']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-control']} */ ;
    /** @type {__VLS_StyleScopedClasses['widget-control']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "widget-cell" },
    });
    /** @type {__VLS_StyleScopedClasses['widget-cell']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "widget-toolbar" },
    });
    /** @type {__VLS_StyleScopedClasses['widget-toolbar']} */ ;
    if (__VLS_ctx.readOnly) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
            ...{ class: "live-toggle live-state" },
            ...{ class: ({ on: isLive.value }) },
            'data-testid': "live-state",
            title: (isLive.value
                ? 'Live: control changes run the downstream cells'
                : 'Not live: control changes leave the outputs below out of date'),
        });
        /** @type {__VLS_StyleScopedClasses['live-toggle']} */ ;
        /** @type {__VLS_StyleScopedClasses['live-state']} */ ;
        /** @type {__VLS_StyleScopedClasses['on']} */ ;
        let __VLS_0;
        /** @ts-ignore @type { | typeof Zap} */
        Zap;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
        (isLive.value ? ' on' : ' off');
    }
    else {
        __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
            ...{ onClick: (toggleLive) },
            type: "button",
            ...{ class: "live-toggle" },
            ...{ class: ({ on: isLive.value }) },
            title: (isLive.value
                ? 'Live: control changes auto-run downstream cells'
                : 'Off: control changes mark downstream stale (run manually)'),
        });
        /** @type {__VLS_StyleScopedClasses['live-toggle']} */ ;
        /** @type {__VLS_StyleScopedClasses['on']} */ ;
        let __VLS_5;
        /** @ts-ignore @type { | typeof Zap} */
        Zap;
        // @ts-ignore
        const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
        const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
        (isLive.value ? ' on' : ' off');
    }
    if (!descriptors.value.length) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            ...{ class: "widget-empty" },
        });
        /** @type {__VLS_StyleScopedClasses['widget-empty']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.code, __VLS_intrinsics.code)({});
    }
    const __VLS_10 = __VLS_tryAsConstant((descriptors.value));
    for (const [d] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
            key: (d.name),
            ...{ class: "widget-control" },
        });
        /** @type {__VLS_StyleScopedClasses['widget-control']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.label, __VLS_intrinsics.label)({
            ...{ class: "widget-label" },
        });
        /** @type {__VLS_StyleScopedClasses['widget-label']} */ ;
        (d.name);
        if (d.kind === 'slider') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ onInput: (...[$event]) => {
                        void $event;
                        if (!(d.kind === 'slider'))
                            throw 0;
                        return (onSliderInput(d, $event));
                        // @ts-ignore
                        [readOnly, isLive, isLive, isLive, isLive, isLive, isLive, descriptors, descriptors,];
                    } },
                ...{ onChange: (...[$event]) => {
                        void $event;
                        if (!(d.kind === 'slider'))
                            throw 0;
                        return (onSliderCommit(d, $event));
                        // @ts-ignore
                        [];
                    } },
                type: "range",
                min: (num(d.params.min)),
                max: (num(d.params.max, 1)),
                step: (num(d.params.step, 1) || 'any'),
                value: (num(currentValue(d))),
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({
                ...{ class: "widget-value" },
            });
            /** @type {__VLS_StyleScopedClasses['widget-value']} */ ;
            (currentValue(d));
        }
        else if (d.kind === 'number') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ onChange: (...[$event]) => {
                        void $event;
                        if (!!(d.kind === 'slider'))
                            throw 0;
                        if (!(d.kind === 'number'))
                            throw 0;
                        return (onNumber(d, $event));
                        // @ts-ignore
                        [];
                    } },
                type: "number",
                min: d.params.min,
                max: d.params.max,
                value: (num(currentValue(d))),
            });
        }
        else if (d.kind === 'dropdown') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.select, __VLS_intrinsics.select)({
                ...{ onChange: (...[$event]) => {
                        void $event;
                        if (!!(d.kind === 'slider'))
                            throw 0;
                        if (!!(d.kind === 'number'))
                            throw 0;
                        if (!(d.kind === 'dropdown'))
                            throw 0;
                        return (onSelect(d, $event));
                        // @ts-ignore
                        [];
                    } },
                value: (String(currentValue(d))),
            });
            const __VLS_11 = __VLS_tryAsConstant((d.params.options || []));
            for (const [opt] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
                __VLS_asFunctionalElement1(__VLS_intrinsics.option, __VLS_intrinsics.option)({
                    key: (String(opt)),
                    value: (String(opt)),
                });
                (opt);
                // @ts-ignore
                [];
            }
        }
        else if (d.kind === 'checkbox') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ onChange: (...[$event]) => {
                        void $event;
                        if (!!(d.kind === 'slider'))
                            throw 0;
                        if (!!(d.kind === 'number'))
                            throw 0;
                        if (!!(d.kind === 'dropdown'))
                            throw 0;
                        if (!(d.kind === 'checkbox'))
                            throw 0;
                        return (onCheckbox(d, $event));
                        // @ts-ignore
                        [];
                    } },
                type: "checkbox",
                checked: (Boolean(currentValue(d))),
            });
        }
        else if (d.kind === 'text') {
            __VLS_asFunctionalElement1(__VLS_intrinsics.input)({
                ...{ onInput: (...[$event]) => {
                        void $event;
                        if (!!(d.kind === 'slider'))
                            throw 0;
                        if (!!(d.kind === 'number'))
                            throw 0;
                        if (!!(d.kind === 'dropdown'))
                            throw 0;
                        if (!!(d.kind === 'checkbox'))
                            throw 0;
                        if (!(d.kind === 'text'))
                            throw 0;
                        return (onText(d, $event));
                        // @ts-ignore
                        [];
                    } },
                type: "text",
                value: (String(currentValue(d) ?? '')),
            });
        }
        // @ts-ignore
        [];
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeProps: {},
});
export default {};
