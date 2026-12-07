// The Catalogs settings form: `[catalogs.<name>]` blocks as editable rows.

export interface CatalogProperty {
  key: string
  value: string
}

export interface CatalogDraft {
  name: string
  properties: CatalogProperty[]
}

/** How a query names a catalog (`lake.taxi.trips`), so an identifier. As the server checks. */
export const CATALOG_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/

// As the server's `secret_catalog_property`: notebook.toml is committed.
const SECRET_PARTS = ['secret', 'token', 'password', 'account-key']

export function isSecretProperty(key: string): boolean {
  const lowered = key.trim().toLowerCase()
  return lowered === 'credential' || SECRET_PARTS.some((part) => lowered.includes(part))
}

/** The notebook state's `catalogs`, every property a string as PyIceberg takes it. */
export function parseCatalogs(raw: unknown): Record<string, Record<string, string>> {
  const catalogs: Record<string, Record<string, string>> = {}
  if (!raw || typeof raw !== 'object') return catalogs
  for (const [name, properties] of Object.entries(raw as Record<string, unknown>)) {
    if (!properties || typeof properties !== 'object') continue
    catalogs[name] = Object.fromEntries(
      Object.entries(properties as Record<string, unknown>).map(([key, value]) => [
        key,
        typeof value === 'string' ? value : JSON.stringify(value),
      ]),
    )
  }
  return catalogs
}

export function catalogsToDrafts(catalogs: Record<string, Record<string, string>>): CatalogDraft[] {
  return Object.entries(catalogs).map(([name, properties]) => ({
    name,
    properties: Object.entries(properties).map(([key, value]) => ({ key, value })),
  }))
}

/** The blocks to save; a property row with no key is an empty row, left out. */
export function draftsToCatalogs(drafts: CatalogDraft[]): Record<string, Record<string, string>> {
  const catalogs: Record<string, Record<string, string>> = {}
  for (const draft of drafts) {
    const properties: Record<string, string> = {}
    for (const { key, value } of draft.properties) {
      if (key.trim()) properties[key.trim()] = value.trim()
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
  if (others.some((other) => other !== draft && other.name.trim() === name)) {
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
    if (value.trim() && isSecretProperty(k)) {
      return `${k} holds a secret; name a server credential with strata_credential instead`
    }
  }
  return null
}
