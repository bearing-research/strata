// A cell's "Missing package" offer, against the environment's installs.

export function normalizePackageName(pkg: string | null | undefined): string {
  return (pkg || '').trim().toLowerCase()
}

interface SuggestingCell {
  suggestInstall?: string
  suggestInstallLanguage?: 'python' | 'r'
}

/** Drop the offer from each cell that asked for *packageName*, now installed by *action*. */
export function clearInstalledSuggestions(
  cells: SuggestingCell[],
  action: string,
  packageName: string | null | undefined,
): void {
  const language = action === 'add' ? 'python' : action === 'r_add' ? 'r' : null
  const installed = normalizePackageName(packageName)
  if (language === null || !installed) return
  for (const cell of cells) {
    if (
      cell.suggestInstallLanguage === language &&
      normalizePackageName(cell.suggestInstall) === installed
    ) {
      cell.suggestInstall = undefined
      cell.suggestInstallLanguage = undefined
    }
  }
}
