/** Below this width the top bar moves its secondary actions into the overflow menu. */
export const NARROW_HEADER_QUERY = '(max-width: 1279px)';
/** The top bar's overflow menu, in order; a framed editor has no links or delete. */
export function overflowActions(chrome, narrow) {
    const actions = [];
    if (narrow) {
        actions.push('rerunAll');
        if (chrome.pageLinks)
            actions.push('app');
        actions.push('shortcuts');
    }
    if (chrome.pageLinks)
        actions.push('artifacts', 'logs');
    if (chrome.deleteNotebook)
        actions.push('delete');
    return actions;
}
export function connectionStatus(loading, connected) {
    if (loading)
        return { state: 'connecting', label: 'Connecting' };
    return connected
        ? { state: 'connected', label: 'Connected' }
        : { state: 'disconnected', label: 'Not connected' };
}
/** The drawer starts collapsed unless the user left it open. */
export function dagDrawerStartsCollapsed(saved) {
    return saved !== '0';
}
export function settingsAttention(state) {
    return {
        mounts: state.mounts > 0,
        worker: Boolean(state.worker) && state.worker !== 'local',
        environment: state.environmentBusy || state.environmentFailed,
    };
}
/** With nothing to show, the sidebar's width goes to the cells. */
export function sidebarIsRail(settingsOpen, attention) {
    return !settingsOpen && !Object.values(attention).some(Boolean);
}
