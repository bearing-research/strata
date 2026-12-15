// A DuckDB connection's lake: the mounts it exposes as views and the catalog it attaches.
/** The mounts the form offers: those the notebook and its cells declare, then any the
 * connection lists that none declares, so a saved list is never cut short. */
export function mountChoices(declared, listed) {
    const seen = new Set();
    const choices = [];
    for (const name of [...declared, ...listed]) {
        if (!name || seen.has(name))
            continue;
        seen.add(name);
        choices.push(name);
    }
    return choices;
}
/** *list* with *name* added, or removed if it was there. */
export function toggled(list, name) {
    return list.includes(name) ? list.filter((n) => n !== name) : [...list, name];
}
