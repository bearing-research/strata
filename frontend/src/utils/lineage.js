// Adapt the backend's flat lineage graph into the recursive tree the UI
// renders. Edges run from_uri (input) to to_uri (consumer), so a node's
// children are the from_uris of edges pointing at it.
import { outputLabel } from './storeRows.ts';
function tableLabel(uri) {
    // file:///wh#nyc.trips@snapshot=123  →  nyc.trips @ snapshot 123
    const hashIdx = uri.indexOf('#');
    let rest = hashIdx >= 0 ? uri.slice(hashIdx + 1) : uri;
    const snapIdx = rest.indexOf('@snapshot=');
    if (snapIdx >= 0) {
        const table = rest.slice(0, snapIdx);
        const snap = rest.slice(snapIdx + '@snapshot='.length);
        return `${table} @ snapshot ${snap}`;
    }
    return rest;
}
const CELL_OUTPUT = /_cell_([^_]+)_var_([^@]+)/;
/** A cell's output by its cell's name and the output: every one has the same transform. */
function cellOutputLabel(uri, cellName) {
    const match = CELL_OUTPUT.exec(uri);
    if (!match)
        return null;
    const [, cellId, output] = match;
    return `${cellName?.(cellId) || cellId} · ${outputLabel(output, uri)}`;
}
export function lineageToTree(graph, rootUri, cellName) {
    const nodeByUri = new Map(graph.nodes.map((n) => [n.uri, n]));
    const inputsOf = new Map();
    for (const e of graph.edges) {
        const arr = inputsOf.get(e.to_uri);
        if (arr)
            arr.push(e.from_uri);
        else
            inputsOf.set(e.to_uri, [e.from_uri]);
    }
    const seen = new Set();
    function build(uri) {
        seen.add(uri);
        const n = nodeByUri.get(uri);
        const type = n?.type ?? 'artifact';
        // A fetch is named by its URL: it has no transform, and "artifact" would
        // claim it came from this store.
        const label = type === 'table'
            ? tableLabel(uri)
            : type === 'fetch'
                ? uri
                : (cellOutputLabel(uri, cellName) ?? n?.transform_ref ?? 'artifact');
        const children = (inputsOf.get(uri) ?? []).filter((u) => !seen.has(u)).map((u) => build(u));
        return {
            uri,
            label,
            type,
            version: n?.version ?? null,
            children,
            principal: n?.principal ?? null,
            buildEnv: n?.build_env ?? '',
            buildDurationMs: n?.build_duration_ms ?? 0,
            envHash: n?.env_hash ?? '',
        };
    }
    return build(rootUri);
}
/** Flatten the tree to indented rows for simple list rendering. */
export function flattenLineage(root) {
    const rows = [];
    function walk(node, depth) {
        rows.push({ ...node, depth });
        for (const c of node.children)
            walk(c, depth + 1);
    }
    walk(root, 0);
    return rows;
}
