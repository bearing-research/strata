import { splitRequirements } from './packageNames.ts'

// A cell's "Missing package" offer, against the environment's installs.

export function normalizePackageName(pkg: string | null | undefined): string {
  return (pkg || '').trim().toLowerCase()
}

/** The name a requirement installs: Python's without extras or version, folded as
 * PEP 503 folds it; R's as written (R names are case-sensitive). */
function packageKey(pkg: string | null | undefined, language: 'python' | 'r'): string {
  const text = (pkg || '').trim()
  if (language === 'r') return text
  const name = /^[A-Za-z0-9][A-Za-z0-9._-]*/.exec(text)
  return name ? name[0].toLowerCase().replace(/[-_.]+/g, '-') : ''
}

interface SuggestingCell {
  suggestInstall?: string
  suggestInstallLanguage?: 'python' | 'r'
  installedPackage?: string
}

/** Each cell that asked for *packageName*, now installed by *action*, trades its offer
 * for the note that the package is installed. */
export function clearInstalledSuggestions(
  cells: SuggestingCell[],
  action: string,
  packageName: string | null | undefined,
): void {
  const language = action === 'add' ? 'python' : action === 'r_add' ? 'r' : null
  if (language === null) return
  const names = language === 'python' ? splitRequirements(packageName ?? '') : [packageName]
  const installed = new Set(names.map((name) => packageKey(name, language)).filter((key) => key))
  for (const cell of cells) {
    if (
      cell.suggestInstall &&
      cell.suggestInstallLanguage === language &&
      installed.has(packageKey(cell.suggestInstall, language))
    ) {
      cell.installedPackage = cell.suggestInstall
      cell.suggestInstall = undefined
      cell.suggestInstallLanguage = undefined
    }
  }
}
