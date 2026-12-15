/** Recent notebooks in localStorage (up to 20, newest first). */
import { ref } from 'vue';
const STORAGE_KEY = 'strata:recentNotebooks';
const MAX_ENTRIES = 20;
export function normalizeRecentNotebookEntries(input) {
    if (!Array.isArray(input))
        return [];
    return input
        .filter((entry) => typeof entry?.name === 'string' &&
        typeof entry?.path === 'string' &&
        typeof entry?.lastOpened === 'number' &&
        (entry?.sessionId == null || typeof entry.sessionId === 'string'))
        .map((entry) => ({
        name: entry.name,
        path: entry.path,
        lastOpened: entry.lastOpened,
        sessionId: typeof entry.sessionId === 'string' ? entry.sessionId : null,
    }))
        .sort((a, b) => b.lastOpened - a.lastOpened)
        .slice(0, MAX_ENTRIES);
}
export function recordRecentNotebookEntries(currentEntries, name, path, sessionId, now = Date.now()) {
    const nextEntry = {
        name,
        path,
        lastOpened: now,
        sessionId: sessionId ?? null,
    };
    const remaining = currentEntries.filter((entry) => entry.path !== path);
    return [nextEntry, ...remaining].slice(0, MAX_ENTRIES);
}
export function findRecentNotebookBySessionId(currentEntries, sessionId) {
    return currentEntries.find((entry) => entry.sessionId === sessionId) ?? null;
}
export function removeRecentNotebookEntries(currentEntries, path) {
    return currentEntries.filter((entry) => entry.path !== path);
}
const entries = ref(load());
// `typeof localStorage` stays inside the try: with site data blocked the
// getter itself throws.
function load() {
    try {
        if (typeof localStorage === 'undefined') {
            return [];
        }
        const raw = localStorage.getItem(STORAGE_KEY);
        if (!raw)
            return [];
        return normalizeRecentNotebookEntries(JSON.parse(raw));
    }
    catch {
        return [];
    }
}
function save() {
    try {
        if (typeof localStorage === 'undefined') {
            return;
        }
        localStorage.setItem(STORAGE_KEY, JSON.stringify(entries.value));
    }
    catch {
        // localStorage full or disabled: keep the in-memory list.
    }
}
export function useRecentNotebooks() {
    function record(name, path, sessionId) {
        entries.value = recordRecentNotebookEntries(entries.value, name, path, sessionId);
        save();
    }
    function remove(path) {
        entries.value = removeRecentNotebookEntries(entries.value, path);
        save();
    }
    function clear() {
        entries.value = [];
        save();
    }
    function findBySessionId(sessionId) {
        return findRecentNotebookBySessionId(entries.value, sessionId);
    }
    return { entries, record, remove, clear, findBySessionId };
}
