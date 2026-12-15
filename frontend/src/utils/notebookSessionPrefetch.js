let prefetchedNotebookSession = null;
export function primePrefetchedNotebookSession(data) {
    if (!data || typeof data !== 'object') {
        prefetchedNotebookSession = null;
        return;
    }
    const sessionId = data.session_id;
    prefetchedNotebookSession =
        typeof sessionId === 'string' && sessionId.trim()
            ? (data ?? null)
            : null;
}
export function consumePrefetchedNotebookSession(sessionId) {
    if (prefetchedNotebookSession?.session_id !== sessionId) {
        return null;
    }
    const data = prefetchedNotebookSession;
    prefetchedNotebookSession = null;
    return data;
}
export function clearPrefetchedNotebookSession() {
    prefetchedNotebookSession = null;
}
