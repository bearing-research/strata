// The Catalogs settings form: `[catalogs.<name>]` blocks as editable rows.

export interface CatalogProperty {
  key: string
  value: string
  /** The value as the file holds it, sent back unchanged while ``value`` still shows it. */
  original?: unknown
}

export type Catalogs = Record<string, Record<string, unknown>>

export interface CatalogDraft {
  name: string
  properties: CatalogProperty[]
}

/** How a query names a catalog (`lake.taxi.trips`), so an identifier. As the server checks. */
export const CATALOG_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/

// As the server's `secret_catalog_property`: notebook.toml is committed.
const SECRET_PARTS = ['secret', 'token', 'password', 'account-key', 'connection-string']

function uriPassword(value: string): boolean {
  try {
    return new URL(value.trim()).password !== ''
  } catch {
    return false // not a URI
  }
}

export function isSecretProperty(key: string, value = ''): boolean {
  const lowered = key.trim().toLowerCase()
  return (
    lowered === 'credential' ||
    SECRET_PARTS.some((part) => lowered.includes(part)) ||
    (lowered.startsWith('header.') && lowered.includes('authorization')) ||
    uriPassword(value)
  )
}

function shown(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value)
}

/** The notebook state's `catalogs`: each a table of properties, kept as the file has them. */
export function parseCatalogs(raw: unknown): Catalogs {
  const catalogs: Catalogs = {}
  if (!raw || typeof raw !== 'object') return catalogs
  for (const [name, properties] of Object.entries(raw as Record<string, unknown>)) {
    if (properties && typeof properties === 'object' && !Array.isArray(properties)) {
      catalogs[name] = { ...(properties as Record<string, unknown>) }
    }
  }
  return catalogs
}

export function catalogsToDrafts(catalogs: Catalogs): CatalogDraft[] {
  return Object.entries(catalogs).map(([name, properties]) => ({
    name,
    properties: Object.entries(properties).map(([key, original]) => ({
      key,
      value: shown(original),
      original,
    })),
  }))
}

/** The blocks to save; a property row with no key is an empty row, left out. A value
 * not edited goes back as the file had it: a boolean stays one. */
export function draftsToCatalogs(drafts: CatalogDraft[]): Catalogs {
  const catalogs: Catalogs = {}
  for (const draft of drafts) {
    const properties: Record<string, unknown> = {}
    for (const { key, value, original } of draft.properties) {
      if (!key.trim()) continue
      const untouched = original !== undefined && value === shown(original)
      properties[key.trim()] = untouched ? original : value.trim()
    }
    catalogs[draft.name.trim()] = properties
  }
  return catalogs
}

/** Why *draft* cannot be saved beside *others*, or null. */
export function catalogProblem(draft: CatalogDraft, others: CatalogDraft[]): string | null {
  const name = draft.name.trim()
  if (!name) return 'Catalog name is required'
  if (!CATALOG_NAME.test(name))
    return 'Use letters, digits and underscores, not starting with a digit'
  // DuckDB folds names, so two that differ only in case are one catalog to a query.
  const folded = name.toLowerCase()
  if (others.some((other) => other !== draft && other.name.trim().toLowerCase() === folded)) {
    return `Duplicate name: ${name}`
  }
  const keys = new Set<string>()
  for (const { key, value } of draft.properties) {
    const k = key.trim()
    if (!k) {
      if (value.trim()) return 'A property with a value needs a name'
      continue
    }
    if (keys.has(k)) return `Duplicate property: ${k}`
    keys.add(k)
    if (value.trim() && isSecretProperty(k, value)) {
      return `${k} holds a secret; name a server credential with strata_credential instead`
    }
  }
  return null
}
