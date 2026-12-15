import { createRouter, createWebHashHistory } from 'vue-router';
import HomePage from './views/HomePage.vue';
const loadNotebookPage = () => import('./views/NotebookPage.vue');
let notebookPagePrefetch = null;
export function preloadNotebookRoute() {
    notebookPagePrefetch ??= loadNotebookPage();
    return notebookPagePrefetch;
}
const router = createRouter({
    history: createWebHashHistory(),
    routes: [
        { path: '/', name: 'home', component: HomePage },
        {
            path: '/notebook/:sessionId',
            name: 'notebook',
            component: loadNotebookPage,
            props: true,
        },
        {
            path: '/app/:sessionId',
            name: 'app',
            component: () => import('./views/AppView.vue'),
            props: true,
        },
        {
            path: '/logs',
            name: 'logs',
            component: () => import('./views/LogsPage.vue'),
        },
        {
            path: '/artifacts',
            name: 'artifacts',
            component: () => import('./views/ArtifactsPage.vue'),
        },
        {
            path: '/notebook/:sessionId/artifacts',
            name: 'notebook-artifacts',
            component: () => import('./views/ArtifactsPage.vue'),
            props: true,
        },
    ],
});
export default router;
