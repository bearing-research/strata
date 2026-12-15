// What a selected DAG node connects to: everything upstream and downstream of it.
function reach(start, next) {
    const seen = new Set();
    const stack = [start];
    while (stack.length) {
        for (const id of next.get(stack.pop()) ?? []) {
            if (!seen.has(id) && id !== start) {
                seen.add(id);
                stack.push(id);
            }
        }
    }
    return seen;
}
export function dagLineage(selected, edges) {
    const upstream = new Map();
    const downstream = new Map();
    for (const { from, to } of edges) {
        upstream.set(to, [...(upstream.get(to) ?? []), from]);
        downstream.set(from, [...(downstream.get(from) ?? []), to]);
    }
    return { ancestors: reach(selected, upstream), descendants: reach(selected, downstream) };
}
/** False for an edge that skips the selection, such as an ancestor straight to a descendant. */
export function edgeOnLineage(edge, selected, lineage) {
    const { ancestors, descendants } = lineage;
    const upstreamSide = ancestors.has(edge.from) && (edge.to === selected || ancestors.has(edge.to));
    const downstreamSide = descendants.has(edge.to) && (edge.from === selected || descendants.has(edge.from));
    return upstreamSide || downstreamSide;
}
