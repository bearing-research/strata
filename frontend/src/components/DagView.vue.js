/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/template-helpers.d.ts" />
/// <reference types="../../../../../../root/.npm/_npx/2db181330ea4b15b/node_modules/@vue/language-core/types/props-fallback.d.ts" />
import * as dagre from '@dagrejs/dagre';
import { PanelBottom, PanelRight } from '@lucide/vue';
import { computed, onMounted, onUnmounted, reactive, ref } from 'vue';
import { useNotebook } from '../stores/notebook';
import { cellState } from '../utils/cellState';
import { LABEL_HEIGHT, labelAnchor, placeEdgeLabels } from '../utils/dagLabels';
import { dagLineage, edgeOnLineage } from '../utils/dagLineage';
import { DOCK_MIN_FIT_SCALE, panToCenter, viewBox as dagViewBox } from '../utils/dagViewport';
const { defineProps, defineEmits, defineModel, } = {};
const props = defineProps();
const __VLS_emit = defineEmits();
// Held by the page, so moving the graph between the drawer and the dock keeps it.
const selected = defineModel('selected', { default: (__VLS_asDefaultFactory(null, () => props)) });
const { notebook, orderedCells, dagEdges } = useNotebook();
// Node width follows the label (estimated at ~6.6px/char at 11px) but is
// capped and ellipsized: unbounded widths make dagre lay out lopsided.
const nodeHeight = 36;
const charWidthPx = 6.6;
const nodeIconPx = 12;
const nodePaddingPx = 36;
const minNodeWidth = 110;
const maxNodeWidth = 260;
const maxLabelLen = Math.floor((maxNodeWidth - nodePaddingPx) / charWidthPx);
function widthForLabel(label) {
    const estimated = label.length * charWidthPx + nodePaddingPx;
    return Math.max(minNodeWidth, Math.min(maxNodeWidth, estimated));
}
const layout = computed(() => {
    // Inactive variants show as the active node's stacked card; markdown cells
    // have no edges and render in the Notes panel instead.
    const cells = orderedCells.value.filter((c) => c.variantActive !== false && c.language !== 'markdown');
    if (cells.length === 0)
        return { nodes: [], edges: [] };
    const variantGroupSizes = new Map();
    for (const g of notebook.variantGroups) {
        variantGroupSizes.set(g.group, g.members.length);
    }
    const g = new dagre.graphlib.Graph();
    g.setGraph({
        rankdir: 'TB',
        nodesep: 24,
        ranksep: 48,
        marginx: 24,
        marginy: 24,
    });
    g.setDefaultEdgeLabel(() => ({}));
    // Up front, so dagre routes edges around the real box.
    const nodeWidths = new Map();
    for (const c of cells) {
        const name = c.annotations?.name;
        const defines = c.defines.length ? c.defines.join(', ') : null;
        const rawLabel = name || defines || c.id.slice(0, 8);
        nodeWidths.set(c.id, widthForLabel(rawLabel));
    }
    for (const c of cells) {
        g.setNode(c.id, { width: nodeWidths.get(c.id) ?? minNodeWidth, height: nodeHeight });
    }
    // Dedupe by from+to: several variables can connect the same pair.
    const edgeSet = new Set();
    for (const e of dagEdges.value) {
        const key = `${e.from_cell_id}->${e.to_cell_id}`;
        if (!edgeSet.has(key)) {
            edgeSet.add(key);
            g.setEdge(e.from_cell_id, e.to_cell_id);
        }
    }
    dagre.layout(g);
    const nodeMap = new Map();
    const nodes = [];
    for (const c of cells) {
        const dagreNode = g.node(c.id);
        if (!dagreNode)
            continue;
        const name = c.annotations?.name;
        const defines = c.defines.length ? c.defines.join(', ') : null;
        const rawLabel = name || defines || c.id.slice(0, 8);
        const label = rawLabel.length > maxLabelLen ? rawLabel.slice(0, maxLabelLen - 1) + '\u2026' : rawLabel;
        const groupSize = c.variantGroup ? (variantGroupSizes.get(c.variantGroup) ?? 0) : 0;
        const node = {
            id: c.id,
            x: dagreNode.x,
            y: dagreNode.y,
            width: nodeWidths.get(c.id) ?? minNodeWidth,
            label,
            fullLabel: rawLabel,
            state: cellState(c),
            variantSiblings: groupSize > 1 ? groupSize - 1 : 0,
            variantGroup: c.variantGroup ?? null,
            variantName: c.variantName ?? null,
        };
        nodes.push(node);
        nodeMap.set(c.id, node);
    }
    // One edge per (from, to) pair labelled "x, y, z"; per-variable arrows
    // would stack their labels illegibly at the same midpoint.
    const edgeGroups = new Map();
    for (const e of dagEdges.value) {
        const from = nodeMap.get(e.from_cell_id);
        const to = nodeMap.get(e.to_cell_id);
        if (!from || !to)
            continue;
        const key = `${e.from_cell_id}->${e.to_cell_id}`;
        const existing = edgeGroups.get(key);
        if (existing) {
            if (!existing.vars.includes(e.variable))
                existing.vars.push(e.variable);
        }
        else {
            edgeGroups.set(key, { from, to, vars: [e.variable] });
        }
    }
    const edges = [];
    for (const [, group] of edgeGroups) {
        const dagreEdge = g.edge(group.from.id, group.to.id);
        const points = dagreEdge?.points ?? [
            { x: group.from.x, y: group.from.y + nodeHeight / 2 },
            { x: group.to.x, y: group.to.y - nodeHeight / 2 },
        ];
        edges.push({
            from: group.from,
            to: group.to,
            variable: group.vars.join(', '),
            points,
            label: null,
        });
    }
    const labelSpots = placeEdgeLabels(edges.map((e) => {
        const mid = e.points[Math.floor(e.points.length / 2)];
        return labelAnchor(mid, e.from.x, e.to.x, e.variable);
    }), nodes.map((n) => ({
        x: n.x - n.width / 2,
        y: n.y - nodeHeight / 2,
        width: n.width,
        height: nodeHeight,
    })));
    edges.forEach((e, i) => {
        e.label = labelSpots[i];
    });
    return { nodes, edges };
});
const nodes = computed(() => layout.value.nodes);
const edges = computed(() => layout.value.edges);
// A selected cell that was deleted or left the graph selects nothing.
const activeSelection = computed(() => nodes.value.some((n) => n.id === selected.value) ? selected.value : null);
const lineage = computed(() => activeSelection.value
    ? dagLineage(activeSelection.value, edges.value.map((e) => ({ from: e.from.id, to: e.to.id })))
    : null);
function nodeDimmed(id) {
    if (!lineage.value)
        return false;
    return (id !== activeSelection.value &&
        !lineage.value.ancestors.has(id) &&
        !lineage.value.descendants.has(id));
}
function edgeDimmed(e) {
    if (!lineage.value || !activeSelection.value)
        return false;
    return !edgeOnLineage({ from: e.from.id, to: e.to.id }, activeSelection.value, lineage.value);
}
const svgWidth = computed(() => {
    if (nodes.value.length === 0)
        return 240;
    let maxX = 0;
    for (const n of nodes.value)
        maxX = Math.max(maxX, n.x + n.width / 2);
    return maxX + 24;
});
const svgHeight = computed(() => {
    if (nodes.value.length === 0)
        return 100;
    let maxY = 0;
    for (const n of nodes.value)
        maxY = Math.max(maxY, n.y + nodeHeight / 2);
    return maxY + 24;
});
const pan = reactive({ x: 0, y: 0 });
const zoom = ref(1);
const isPanning = ref(false);
const panStart = reactive({ x: 0, y: 0, panX: 0, panY: 0 });
// A click ends every pan, so one that moved doesn't select.
const panned = ref(false);
const PAN_SLOP_PX = 3;
const viewportEl = ref(null);
const panel = reactive({ width: 0, height: 0 });
const minFitScale = computed(() => (props.docked ? DOCK_MIN_FIT_SCALE : undefined));
const viewBox = computed(() => {
    // Before the first measure, the whole graph.
    if (!panel.width || !panel.height)
        return `0 0 ${svgWidth.value} ${svgHeight.value}`;
    const box = dagViewBox({
        graphWidth: svgWidth.value,
        graphHeight: svgHeight.value,
        panelWidth: panel.width,
        panelHeight: panel.height,
        zoom: zoom.value,
        panX: pan.x,
        panY: pan.y,
        minFitScale: minFitScale.value,
    });
    return `${box.x} ${box.y} ${box.width} ${box.height}`;
});
// Moving to the dock remounts this, and its narrower panel can leave the selection off screen.
// The drawer shows the whole graph, so panning there would only push part of it out of view.
function centerSelection() {
    const node = nodes.value.find((n) => n.id === activeSelection.value);
    if (!node)
        return;
    const { panX, panY } = panToCenter({
        graphWidth: svgWidth.value,
        graphHeight: svgHeight.value,
        panelWidth: panel.width,
        panelHeight: panel.height,
        zoom: zoom.value,
        minFitScale: minFitScale.value,
    }, node);
    pan.x = panX;
    pan.y = panY;
}
let panelObserver = null;
onMounted(() => {
    if (!viewportEl.value)
        return;
    let first = true;
    panelObserver = new ResizeObserver(([entry]) => {
        panel.width = entry.contentRect.width;
        panel.height = entry.contentRect.height;
        if (first && props.docked)
            centerSelection();
        first = false;
    });
    panelObserver.observe(viewportEl.value);
});
onUnmounted(() => panelObserver?.disconnect());
function onWheel(e) {
    e.preventDefault();
    const factor = e.deltaY > 0 ? 0.9 : 1.1;
    const newZoom = Math.max(0.3, Math.min(3, zoom.value * factor));
    zoom.value = newZoom;
}
function onMouseDown(e) {
    if (e.button !== 0)
        return;
    isPanning.value = true;
    panned.value = false;
    panStart.x = e.clientX;
    panStart.y = e.clientY;
    panStart.panX = pan.x;
    panStart.panY = pan.y;
}
function onMouseMove(e) {
    if (!isPanning.value)
        return;
    if (Math.abs(e.clientX - panStart.x) > PAN_SLOP_PX ||
        Math.abs(e.clientY - panStart.y) > PAN_SLOP_PX) {
        panned.value = true;
    }
    pan.x = panStart.panX + (e.clientX - panStart.x);
    pan.y = panStart.panY + (e.clientY - panStart.y);
}
function onMouseUp() {
    isPanning.value = false;
}
function resetView() {
    pan.x = 0;
    pan.y = 0;
    zoom.value = 1;
}
function selectNode(cellId) {
    selected.value = cellId;
    scrollToCell(cellId);
}
function onNodeClick(cellId) {
    if (!panned.value)
        selectNode(cellId);
}
function clearSelection() {
    if (!panned.value)
        selected.value = null;
}
function scrollToCell(cellId) {
    const el = document.querySelector(`[data-testid="notebook-cell"][data-cell-id="${cellId}"]`);
    if (el) {
        el.scrollIntoView({ behavior: 'smooth', block: 'center' });
        el.classList.add('dag-jump-highlight');
        setTimeout(() => el.classList.remove('dag-jump-highlight'), 1500);
    }
}
/** Build a smooth path through dagre's edge points */
function edgePath(points) {
    if (points.length < 2)
        return '';
    const [start, ...rest] = points;
    let d = `M ${start.x} ${start.y}`;
    if (rest.length === 1) {
        d += ` L ${rest[0].x} ${rest[0].y}`;
    }
    else {
        for (let i = 0; i < rest.length - 1; i += 2) {
            const cp = rest[i];
            const end = rest[i + 1] ?? rest[i];
            d += ` Q ${cp.x} ${cp.y}, ${end.x} ${end.y}`;
        }
        if (rest.length % 2 === 1) {
            d += ` L ${rest[rest.length - 1].x} ${rest[rest.length - 1].y}`;
        }
    }
    return d;
}
const __VLS_defaultModels = {
    'selected': __VLS_asDefaultFactory(null, () => props),
};
void __VLS_defaultModels;
let __VLS_modelEmit;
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
const __VLS_dotValueBindings = () => ({
    activeSelection: {},
    CELL_STATES: {},
});
const __VLS_template = () => {
    const { activeSelection, CELL_STATES } = __VLS_dotValueBindings();
    void {};
    /** @type {__VLS_StyleScopedClasses['dag-reset']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-viewport']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-node']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-node']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-node']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-node-box']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "dag-panel" },
    });
    /** @type {__VLS_StyleScopedClasses['dag-panel']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "dag-header" },
    });
    /** @type {__VLS_StyleScopedClasses['dag-header']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.span, __VLS_intrinsics.span)({});
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ class: "dag-actions" },
    });
    /** @type {__VLS_StyleScopedClasses['dag-actions']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (resetView) },
        ...{ class: "dag-reset" },
        title: "Reset zoom",
    });
    /** @type {__VLS_StyleScopedClasses['dag-reset']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.button, __VLS_intrinsics.button)({
        ...{ onClick: (...[$event]) => {
                void $event;
                return (__VLS_ctx.$emit('toggleDock'));
                // @ts-ignore
                [$emit,];
            } },
        ...{ class: "dag-reset dag-dock-toggle" },
        'data-testid': "dag-dock-toggle",
        'aria-label': (__VLS_ctx.docked ? 'Move the graph to the bottom drawer' : 'Dock the graph on the right'),
        title: (__VLS_ctx.docked ? 'Move the graph to the bottom drawer' : 'Dock the graph on the right'),
    });
    /** @type {__VLS_StyleScopedClasses['dag-reset']} */ ;
    /** @type {__VLS_StyleScopedClasses['dag-dock-toggle']} */ ;
    if (__VLS_ctx.docked) {
        let __VLS_0;
        /** @ts-ignore @type { | typeof PanelBottom} */
        PanelBottom;
        // @ts-ignore
        const __VLS_1 = __VLS_asFunctionalComponent1(__VLS_0, new {}({}));
        const __VLS_2 = __VLS_1({}, ...__VLS_functionalComponentArgsRest(__VLS_1));
    }
    else {
        let __VLS_5;
        /** @ts-ignore @type { | typeof PanelRight} */
        PanelRight;
        // @ts-ignore
        const __VLS_6 = __VLS_asFunctionalComponent1(__VLS_5, new {}({}));
        const __VLS_7 = __VLS_6({}, ...__VLS_functionalComponentArgsRest(__VLS_6));
    }
    __VLS_asFunctionalElement1(__VLS_intrinsics.div, __VLS_intrinsics.div)({
        ...{ onWheel: (onWheel) },
        ...{ onMousedown: (onMouseDown) },
        ...{ onMousemove: (onMouseMove) },
        ...{ onMouseup: (onMouseUp) },
        ...{ onMouseleave: (onMouseUp) },
        ...{ onClick: (clearSelection) },
        ref: "viewportEl",
        ...{ class: "dag-viewport" },
    });
    /** @type {__VLS_StyleScopedClasses['dag-viewport']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.svg, __VLS_intrinsics.svg)({
        width: "100%",
        height: "100%",
        viewBox: (__VLS_unwrap(viewBox, {})[0]),
        preserveAspectRatio: "xMidYMid meet",
        ...{ class: "dag-svg" },
    });
    /** @type {__VLS_StyleScopedClasses['dag-svg']} */ ;
    __VLS_asFunctionalElement1(__VLS_intrinsics.defs, __VLS_intrinsics.defs)({});
    __VLS_asFunctionalElement1(__VLS_intrinsics.marker, __VLS_intrinsics.marker)({
        id: "arrow",
        viewBox: "0 0 10 10",
        refX: "10",
        refY: "5",
        markerWidth: "6",
        markerHeight: "6",
        orient: "auto-start-reverse",
    });
    __VLS_asFunctionalElement1(__VLS_intrinsics.path)({
        d: "M 0 0 L 10 5 L 0 10 z",
        fill: "var(--text-muted)",
    });
    const __VLS_10 = __VLS_tryAsConstant((__VLS_unwrap(edges, {})[0]));
    for (const [e, i] of __VLS_vFor(__VLS_nonNull(__VLS_10))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.path, __VLS_intrinsics.path)({
            key: ('e' + i),
            ...{ class: ({ 'dag-dimmed': edgeDimmed(e) }) },
            d: (edgePath(e.points)),
            fill: "none",
            stroke: "var(--text-muted)",
            'stroke-width': "1.5",
            'marker-end': "url(#arrow)",
        });
        /** @type {__VLS_StyleScopedClasses['dag-dimmed']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.title, __VLS_intrinsics.title)({});
        (e.variable);
        // @ts-ignore
        [docked, docked, docked, viewBox, edges,];
    }
    const __VLS_11 = __VLS_tryAsConstant((__VLS_unwrap(edges, {})[0]));
    for (const [e, i] of __VLS_vFor(__VLS_nonNull(__VLS_11))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.template)({
            key: ('el' + i),
        });
        if (e.label) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.text, __VLS_intrinsics.text)({
                ...{ class: ({ 'dag-dimmed': edgeDimmed(e) }) },
                x: (e.label.x),
                y: (e.label.y + __VLS_unwrap(LABEL_HEIGHT, {})[0] - 2),
                fill: "var(--cat-surface2)",
                'font-size': "9",
                'font-family': "JetBrains Mono, Fira Code, monospace",
            });
            /** @type {__VLS_StyleScopedClasses['dag-dimmed']} */ ;
            (e.variable);
        }
        // @ts-ignore
        [edges, LABEL_HEIGHT,];
    }
    const __VLS_12 = __VLS_tryAsConstant((__VLS_unwrap(nodes, {})[0]));
    for (const [n] of __VLS_vFor(__VLS_nonNull(__VLS_12))) {
        __VLS_asFunctionalElement1(__VLS_intrinsics.g, __VLS_intrinsics.g)({
            ...{ onClick: (...[$event]) => {
                    void $event;
                    return (onNodeClick(n.id));
                    // @ts-ignore
                    [nodes,];
                } },
            ...{ onKeydown: (...[$event]) => {
                    void $event;
                    return (selectNode(n.id));
                    // @ts-ignore
                    [];
                } },
            key: (n.id),
            ...{ class: "dag-node" },
            ...{ class: ([
                    `state-${n.state}`,
                    { 'dag-selected': n.id === activeSelection.value, 'dag-dimmed': nodeDimmed(n.id) },
                ]) },
            'data-testid': (`dag-node-${n.id}`),
            role: "button",
            tabindex: "0",
            'aria-label': (`Go to ${n.fullLabel}, ${CELL_STATES.value[n.state].label}, and show what it connects to`),
            'aria-pressed': (n.id === activeSelection.value),
        });
        /** @type {__VLS_StyleScopedClasses['dag-node']} */ ;
        /** @type {__VLS_StyleScopedClasses['dag-selected']} */ ;
        /** @type {__VLS_StyleScopedClasses['dag-dimmed']} */ ;
        if (n.variantSiblings > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.rect)({
                x: (n.x - n.width / 2 + 6),
                y: (n.y - __VLS_unwrap(nodeHeight, {})[0] / 2 + 6),
                width: (n.width),
                height: (__VLS_unwrap(nodeHeight, {})[0]),
                rx: "6",
                fill: "var(--state-tint)",
                stroke: "var(--state)",
                'stroke-width': "1",
                opacity: "0.35",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.rect)({
                x: (n.x - n.width / 2 + 3),
                y: (n.y - __VLS_unwrap(nodeHeight, {})[0] / 2 + 3),
                width: (n.width),
                height: (__VLS_unwrap(nodeHeight, {})[0]),
                rx: "6",
                fill: "var(--state-tint)",
                stroke: "var(--state)",
                'stroke-width': "1",
                opacity: "0.65",
            });
        }
        __VLS_asFunctionalElement1(__VLS_intrinsics.rect)({
            ...{ class: "dag-node-box" },
            x: (n.x - n.width / 2),
            y: (n.y - __VLS_unwrap(nodeHeight, {})[0] / 2),
            width: (n.width),
            height: (__VLS_unwrap(nodeHeight, {})[0]),
            rx: "6",
            fill: "var(--state-tint)",
            stroke: "var(--state)",
            'stroke-width': "1.5",
        });
        /** @type {__VLS_StyleScopedClasses['dag-node-box']} */ ;
        const __VLS_13 = (CELL_STATES.value[n.state].icon);
        // @ts-ignore
        const __VLS_14 = __VLS_asFunctionalComponent1(__VLS_13, new {}({
            // @ts-ignore
            ...{ class: "dag-node-icon" },
            // @ts-ignore
            x: (n.x - n.width / 2 + 8),
            // @ts-ignore
            y: (n.y - __VLS_unwrap(nodeIconPx, {})[0] / 2),
            // @ts-ignore
            width: (__VLS_unwrap(nodeIconPx, {})[0]),
            // @ts-ignore
            height: (__VLS_unwrap(nodeIconPx, {})[0]),
            // @ts-ignore
            fill: (n.state === 'ready' ? 'currentColor' : 'none'),
        }));
        const __VLS_15 = __VLS_14({
            ...{ class: "dag-node-icon" },
            x: (n.x - n.width / 2 + 8),
            y: (n.y - __VLS_unwrap(nodeIconPx, {})[0] / 2),
            width: (__VLS_unwrap(nodeIconPx, {})[0]),
            height: (__VLS_unwrap(nodeIconPx, {})[0]),
            fill: (n.state === 'ready' ? 'currentColor' : 'none'),
        }, ...__VLS_functionalComponentArgsRest(__VLS_14));
        /** @type {__VLS_StyleScopedClasses['dag-node-icon']} */ ;
        __VLS_asFunctionalElement1(__VLS_intrinsics.text, __VLS_intrinsics.text)({
            x: (n.x + __VLS_unwrap(nodeIconPx, {})[0] / 2),
            y: (n.y + 4),
            'text-anchor': "middle",
            fill: "var(--text-primary)",
            'font-size': "11",
        });
        __VLS_asFunctionalElement1(__VLS_intrinsics.title, __VLS_intrinsics.title)({});
        (n.variantSiblings > 0
            ? `${n.fullLabel}\n${CELL_STATES.value[n.state].label}\nVariant: ${n.variantName} (${n.variantSiblings + 1} options in ${n.variantGroup})`
            : `${n.fullLabel}\n${CELL_STATES.value[n.state].label}`);
        (n.label);
        if (n.variantSiblings > 0) {
            __VLS_asFunctionalElement1(__VLS_intrinsics.g, __VLS_intrinsics.g)({});
            __VLS_asFunctionalElement1(__VLS_intrinsics.rect)({
                x: (n.x + n.width / 2 - 36),
                y: (n.y - __VLS_unwrap(nodeHeight, {})[0] / 2 - 6),
                width: "34",
                height: "14",
                rx: "3",
                fill: "var(--accent-primary, #4c8bf5)",
                opacity: "0.9",
            });
            __VLS_asFunctionalElement1(__VLS_intrinsics.text, __VLS_intrinsics.text)({
                x: (n.x + n.width / 2 - 19),
                y: (n.y - __VLS_unwrap(nodeHeight, {})[0] / 2 + 4),
                'text-anchor': "middle",
                fill: "white",
                'font-size': "9",
                'font-family': "JetBrains Mono, Fira Code, monospace",
                'font-weight': "600",
            });
            (n.variantName);
        }
        // @ts-ignore
        [activeSelection, activeSelection, CELL_STATES, CELL_STATES, CELL_STATES, CELL_STATES, nodeHeight, nodeHeight, nodeHeight, nodeHeight, nodeHeight, nodeHeight, nodeHeight, nodeHeight, nodeIconPx, nodeIconPx, nodeIconPx, nodeIconPx,];
    }
    // @ts-ignore
    [];
    return {};
};
void [__VLS_template];
const __VLS_export = (await import('vue')).defineComponent({
    __typeEmits: {},
    __typeProps: {},
    props: {},
});
export default {};
