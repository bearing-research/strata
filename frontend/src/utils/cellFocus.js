// Moving the cursor between cells: each cell registers how to edit and select it.
const handles = new Map();
// A cell just added has no handle until it mounts.
let pending = null;
export function registerCellFocus(id, handle) {
    handles.set(id, handle);
    if (pending?.id === id) {
        const { at } = pending;
        pending = null;
        editCell(id, at);
    }
    return () => {
        if (handles.get(id) === handle)
            handles.delete(id);
    };
}
/** Edit the cell, or select it when it shows no editor (a folded cell, a widget). */
export function editCell(id, at = 'start') {
    const handle = handles.get(id);
    if (!handle) {
        const request = { id, at };
        pending = request;
        // A cell added mounts on Vue's next flush, a microtask; one that has not by
        // then (hidden, or gone) must not take the cursor whenever it shows.
        setTimeout(() => {
            if (pending === request)
                pending = null;
        }, 0);
        return;
    }
    pending = null;
    if (!handle.edit(at))
        handle.select();
}
export function selectCell(id) {
    pending = null;
    handles.get(id)?.select();
}
/** The cell *step* places from *id* in *ids*, or null past either end. */
export function neighborCell(ids, id, step) {
    const index = ids.indexOf(id);
    if (index < 0)
        return null;
    return ids[index + step] ?? null;
}
