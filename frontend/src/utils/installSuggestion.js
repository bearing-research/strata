// A cell's "Missing package" offer, against the environment's installs.
export function normalizePackageName(pkg) {
    return (pkg || '').trim().toLowerCase();
}
/** The name a requirement installs: Python's without extras or version, folded as
 * PEP 503 folds it; R's as written (R names are case-sensitive). */
function packageKey(pkg, language) {
    const text = (pkg || '').trim();
    if (language === 'r')
        return text;
    const name = /^[A-Za-z0-9][A-Za-z0-9._-]*/.exec(text);
    return name ? name[0].toLowerCase().replace(/[-_.]+/g, '-') : '';
}
/** Each cell that asked for *packageName*, now installed by *action*, trades its offer
 * for the note that the package is installed. */
export function clearInstalledSuggestions(cells, action, packageName) {
    const language = action === 'add' ? 'python' : action === 'r_add' ? 'r' : null;
    if (language === null)
        return;
    const installed = packageKey(packageName, language);
    if (!installed)
        return;
    for (const cell of cells) {
        if (cell.suggestInstall &&
            cell.suggestInstallLanguage === language &&
            packageKey(cell.suggestInstall, language) === installed) {
            cell.installedPackage = cell.suggestInstall;
            cell.suggestInstall = undefined;
            cell.suggestInstallLanguage = undefined;
        }
    }
}
