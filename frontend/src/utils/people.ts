// Strata knows people by the identity its proxy sends, which can be an opaque id
// ("user_01J..."). A platform framing the editor can say what each is called.

export type PeopleNames = Record<string, string>

const TYPE = 'strata:host:people'

/** The names in a framing page's `strata:host:people` message, or `null` for any other. */
export function peopleFromMessage(data: unknown): PeopleNames | null {
  if (!data || typeof data !== 'object') return null
  const { type, people } = data as { type?: unknown; people?: unknown }
  if (type !== TYPE || !people || typeof people !== 'object') return null
  return Object.fromEntries(
    Object.entries(people).filter(
      (entry): entry is [string, string] => typeof entry[1] === 'string' && entry[1].trim() !== '',
    ),
  )
}

/** What to call `identity`: its given name, else the identity itself. */
export function nameOf(names: PeopleNames, identity: string): string {
  return Object.hasOwn(names, identity) ? names[identity]! : identity
}
