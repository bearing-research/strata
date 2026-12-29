const INSTALL =
  /^[!%]?\s*(?:python3?\s+-m\s+)?(?:uv\s+add|(?:uv\s+)?pip3?\s+install|(?:conda|mamba)\s+install|poetry\s+add)(?:\s+|$)/i
const UPGRADE_OR_QUIET = /(?:^|\s)(?:-U|--upgrade|-q|--quiet)(?=\s|$)/g
const QUOTED = /(^|\s)(["'])([^"']*)\2(?=\s|$)/g
// Names on PyPI, all of them, so another tool's command would install its own words.
const COMMAND_WORDS =
  /^(?:pip3?|uv|conda|mamba|micromamba|poetry|pipenv|pdm|pixi|python3?|sudo|install|uninstall|add|remove)$/i

// `pandas scipy>=1.11` or `pandas, scipy>=1.11` as its requirements. A comma inside a specifier
// (`numpy>=1,<3`) or extras (`uvicorn[http2, standard]`) splits nothing, nor does anything in
// a requirement with a URL or a marker.
export function splitRequirements(text: string): string[] {
  if (/[@;]/.test(text)) return [text]
  return text.split(/(?:\s*,\s*|\s+)(?=[A-Za-z])(?![^[\]]*\])/).filter((name) => name)
}

// What a person types in the package box, as the requirements it names: `pandas matplotlib`,
// or a pasted `pip install 'scipy>=1.11' pandas`.
// Throws an Error that says what to type when it is some other command.
export function packageNames(typed: string): string[] {
  const text = typed.trim().replace(INSTALL, '').replace(UPGRADE_OR_QUIET, ' ').trim()
  // A marker's quotes are its own.
  const unquoted = text.includes(';') ? text : text.replace(QUOTED, '$1$3')
  const names = splitRequirements(unquoted)
  if (names.length === 0 || (names.length > 1 && names.some((name) => COMMAND_WORDS.test(name)))) {
    throw new Error('Type only the packages to install, such as pandas scipy>=1.11')
  }
  return names
}
