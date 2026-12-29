// Adapt the backend's flat lineage graph into the recursive tree the UI
// renders. Edges run from_uri (input) to to_uri (consumer), so a node's
// children are the from_uris of edges pointing at it.

import type { LineageGraph } from '../composables/useStrata'
import { outputLabel } from './storeRows.ts'

export interface LineageTreeNode {
  uri: string
  label: string
  type: string // 'artifact' | 'table' | 'fetch' | 'mount'
  version: number | null
  children: LineageTreeNode[]
  /**
   * Who computed this step, on what, and how long it took. Matters once a step
   * can come from a teammate's machine. Absent for tables and older results.
   */
  principal: string | null
  buildEnv: string
  buildDurationMs: number
  /**
   * Which package set (``buildEnv`` is the platform). Together they are the
   * environment identity that explains "you got a cache hit and I did not".
   */
  envHash: string
  /** The published dataset a fetch or a mount is from. */
  doi: string | null
}

function tableLabel(uri: string): string {
  // file:///wh#nyc.trips@snapshot=123  →  nyc.trips @ snapshot 123
  const hashIdx = uri.indexOf('#')
  let rest = hashIdx >= 0 ? uri.slice(hashIdx + 1) : uri
  const snapIdx = rest.indexOf('@snapshot=')
  if (snapIdx >= 0) {
    const table = rest.slice(0, snapIdx)
    const snap = rest.slice(snapIdx + '@snapshot='.length)
    return `${table} @ snapshot ${snap}`
  }
  return rest
}

const CELL_OUTPUT = /_cell_([^_]+)_var_([^@]+)/

/** A cell's output by its cell's name and the output: every one has the same transform. */
function cellOutputLabel(uri: string, cellName?: (cellId: string) => string | null | undefined) {
  const match = CELL_OUTPUT.exec(uri)
  if (!match) return null
  const [, cellId, output] = match
  return `${cellName?.(cellId) || cellId} · ${outputLabel(output, uri)}`
}

export function lineageToTree(
  graph: LineageGraph,
  rootUri: string,
  cellName?: (cellId: string) => string | null | undefined,
): LineageTreeNode {
  const nodeByUri = new Map(graph.nodes.map((n) => [n.uri, n]))
  const inputsOf = new Map<string, string[]>()
  for (const e of graph.edges) {
    const arr = inputsOf.get(e.to_uri)
    if (arr) arr.push(e.from_uri)
    else inputsOf.set(e.to_uri, [e.from_uri])
  }

  const seen = new Set<string>()
  function build(uri: string): LineageTreeNode {
    seen.add(uri)
    const n = nodeByUri.get(uri)
    const type = n?.type ?? 'artifact'
    // A fetch or a mount is named by its address: it has no transform, and "artifact"
    // would claim it came from this store.
    const label =
      type === 'table'
        ? tableLabel(uri)
        : type === 'fetch' || type === 'mount'
          ? uri
          : (cellOutputLabel(uri, cellName) ?? n?.transform_ref ?? 'artifact')
    const children = (inputsOf.get(uri) ?? []).filter((u) => !seen.has(u)).map((u) => build(u))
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
      doi: n?.doi ?? null,
    }
  }
  return build(rootUri)
}

/** A DOI's address. Encoded: a DOI may hold `<`, `>` or `#`. */
export function doiUrl(doi: string): string {
  return `https://doi.org/${encodeURIComponent(doi).replaceAll('%2F', '/')}`
}

/** Flatten the tree to indented rows for simple list rendering. */
export function flattenLineage(root: LineageTreeNode): Array<LineageTreeNode & { depth: number }> {
  const rows: Array<LineageTreeNode & { depth: number }> = []
  function walk(node: LineageTreeNode, depth: number) {
    rows.push({ ...node, depth })
    for (const c of node.children) walk(c, depth + 1)
  }
  walk(root, 0)
  return rows
}
