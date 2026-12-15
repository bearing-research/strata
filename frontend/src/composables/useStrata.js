/** REST client for the Strata server. */
import { parseCheckpointRuns } from '../utils/checkpoints';
import { BASE_PATH, strataHttpBase } from '../utils/strataBase';
function isUnknownObject(value) {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}
const DEFAULT_FETCH_TIMEOUT_MS = 30_000;
const STREAM_FETCH_TIMEOUT_MS = 60_000;
const STRATA_BASE = strataHttpBase(import.meta.env.VITE_STRATA_URL, typeof window !== 'undefined' ? window.location.origin : undefined, BASE_PATH);
function isAbortError(error) {
    return error instanceof Error && error.name === 'AbortError';
}
async function fetchWithTimeout(input, init = {}) {
    const { timeoutMs = DEFAULT_FETCH_TIMEOUT_MS, signal, ...rest } = init;
    const controller = new AbortController();
    let timedOut = false;
    const timeoutId = setTimeout(() => {
        timedOut = true;
        controller.abort();
    }, timeoutMs);
    const abortFromSignal = () => controller.abort();
    if (signal) {
        if (signal.aborted) {
            abortFromSignal();
        }
        else {
            signal.addEventListener('abort', abortFromSignal, { once: true });
        }
    }
    try {
        return await fetch(input, { ...rest, signal: controller.signal });
    }
    catch (error) {
        if (timedOut && isAbortError(error)) {
            throw new Error(`Request timed out after ${timeoutMs}ms`);
        }
        throw error;
    }
    finally {
        clearTimeout(timeoutId);
        if (signal) {
            signal.removeEventListener('abort', abortFromSignal);
        }
    }
}
async function readJson(resp) {
    return (await resp.json());
}
// --- Strata API calls -----------------------------------------------------
async function materialize(req) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/materialize`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(req),
    });
    if (!resp.ok) {
        throw new Error(`Strata error: ${resp.status} ${await resp.text()}`);
    }
    return readJson(resp);
}
async function fetchStream(streamId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/streams/${streamId}`, {
        timeoutMs: STREAM_FETCH_TIMEOUT_MS,
    });
    if (!resp.ok)
        throw new Error(`Stream error: ${resp.status}`);
    return resp.arrayBuffer();
}
async function throwApiError(resp, fallback) {
    let payload = null;
    let detail = '';
    try {
        payload = await resp.json();
        if (isUnknownObject(payload)) {
            const apiPayload = payload;
            const rawDetail = apiPayload.detail ?? apiPayload.error;
            if (rawDetail && typeof rawDetail === 'object') {
                detail = String(rawDetail.message || rawDetail.error || '');
            }
            else {
                detail = String(rawDetail || '');
            }
        }
    }
    catch {
        try {
            detail = (await resp.text()).trim();
        }
        catch {
            detail = '';
        }
    }
    if (detail) {
        const error = new Error(detail);
        error.payload = payload;
        throw error;
    }
    const error = new Error(`${fallback}: ${resp.status}`);
    error.payload = payload;
    throw error;
}
// --- Notebook API ---------------------------------------------------------
async function openNotebook(path) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/open`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ path }),
        // Matches the backend's ``_renv_sync`` timeout: a first open with
        // ``renv.lock`` can spend that long compiling R packages from source.
        timeoutMs: 600_000,
    });
    if (!resp.ok) {
        throw new Error(`Failed to open notebook: ${resp.status}`);
    }
    return readJson(resp);
}
async function createNotebook(parentPath, name, pythonVersion, starterCell = false) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/create`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            parent_path: parentPath,
            name,
            ...(pythonVersion ? { python_version: pythonVersion } : {}),
            ...(starterCell ? { starter_cell: true } : {}),
        }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to create notebook');
    }
    return readJson(resp);
}
async function importNotebook(file, options) {
    const form = new FormData();
    form.append('file', file, file.name);
    if (options?.name)
        form.append('name', options.name);
    if (options?.parentPath)
        form.append('parent_path', options.parentPath);
    // The server runs ``uv sync`` for the captured deps, slow on a cold cache.
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/import`, {
        method: 'POST',
        body: form,
        timeoutMs: 120_000,
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to import notebook');
    }
    return readJson(resp);
}
async function renameNotebook(notebookId, name) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/name`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to rename notebook');
    }
    return readJson(resp);
}
async function deleteNotebook(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}`, {
        method: 'DELETE',
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to delete notebook');
    }
    return readJson(resp);
}
async function discoverNotebooks() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/discover`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to discover notebooks');
    }
    return readJson(resp);
}
/** The sample's card picture: the docs gallery's, for the given theme. */
function sampleThumbnailUrl(name, theme) {
    return `${STRATA_BASE}/v1/notebooks/samples/${encodeURIComponent(name)}/thumbnail/${theme}`;
}
async function listSamples() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/samples`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list samples');
    }
    return (await readJson(resp)).samples;
}
async function openSample(name) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/samples/${encodeURIComponent(name)}/open`, {
        method: 'POST',
        // A new venv is synced and warmed before this returns.
        timeoutMs: 600_000,
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to open sample');
    }
    return readJson(resp);
}
async function validateRecentNotebooks(paths) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/recents/validate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ paths }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to validate recent notebooks');
    }
    return readJson(resp);
}
async function deleteNotebookByPath(path) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/delete-by-path`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ path }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to delete notebook');
    }
    return readJson(resp);
}
async function getNotebookRuntimeConfig() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/config`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load notebook config');
    }
    return readJson(resp);
}
// ---- Registry / dashboard ----
// Server registry routes; only the per-cell published list is notebook-scoped.
// Names go into the path unencoded: the route converters expect raw slashes.
async function getNotebookArtifacts(sessionId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${sessionId}/artifacts`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list published artifacts');
    }
    return readJson(resp);
}
async function setAlias(name, alias, artifactId, version) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/names/${name}/aliases/${alias}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ artifact_id: artifactId, version }),
    });
    if (!resp.ok) {
        await throwApiError(resp, `Failed to set ${name}@${alias}`);
    }
    return readJson(resp);
}
async function promoteArtifact(sessionId, artifactId, version, body) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${sessionId}/artifacts/${encodeURIComponent(artifactId)}/v/${version}/promote`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    if (!resp.ok) {
        await throwApiError(resp, `Failed to promote ${body.name}`);
    }
    return readJson(resp);
}
async function getPendingChanges() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/registry/pending`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load pending changes');
    }
    return readJson(resp);
}
/** The decision on the change the panel listed: one that replaced it since is a 409. */
function pendingDecision(change) {
    const { name, alias, action, artifact_id, version, requested_by, requested_at } = change;
    return JSON.stringify({
        name,
        alias,
        reviewed: { action, artifact_id, version, requested_by, requested_at },
    });
}
async function approvePending(change) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/registry/pending/approve`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: pendingDecision(change),
    });
    if (!resp.ok) {
        await throwApiError(resp, `Failed to approve ${change.name}@${change.alias}`);
    }
}
async function rejectPending(change) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/registry/pending/reject`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: pendingDecision(change),
    });
    if (!resp.ok) {
        await throwApiError(resp, `Failed to reject ${change.name}@${change.alias}`);
    }
}
async function getRegistrySummary() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/registry/summary`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load registry summary');
    }
    return readJson(resp);
}
async function getRegistryAudit(name) {
    const url = name
        ? `${STRATA_BASE}/v1/registry/audit?name=${encodeURIComponent(name)}`
        : `${STRATA_BASE}/v1/registry/audit`;
    const resp = await fetchWithTimeout(url);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load registry audit');
    }
    return readJson(resp);
}
async function getLineage(artifactId, version) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/artifacts/${encodeURIComponent(artifactId)}/v/${version}/lineage`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load lineage');
    }
    return readJson(resp);
}
async function getNotebookLineage(sessionId, artifactId, version) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${sessionId}/artifacts/${encodeURIComponent(artifactId)}/v/${version}/lineage`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load lineage');
    }
    return readJson(resp);
}
function applyDataQueryParams(url, opts) {
    if (opts.sortBy) {
        url.searchParams.set('sort_by', opts.sortBy);
        url.searchParams.set('sort_dir', opts.sortDir ?? 'asc');
    }
    if (opts.search) {
        url.searchParams.set('search', opts.search);
    }
    if (opts.filters && opts.filters.length) {
        url.searchParams.set('filters', JSON.stringify(opts.filters));
    }
}
async function getCellData(notebookId, cellId, artifactUri, opts = {}) {
    const url = new URL(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/data`, window.location.origin);
    url.searchParams.set('artifact_uri', artifactUri);
    url.searchParams.set('offset', String(opts.offset ?? 0));
    url.searchParams.set('limit', String(opts.limit ?? 100));
    applyDataQueryParams(url, opts);
    const resp = await fetchWithTimeout(url.toString());
    if (!resp.ok) {
        throw new Error(`Failed to load table page: ${resp.status}`);
    }
    const raw = await readJson(resp);
    return {
        pageable: Boolean(raw.pageable),
        columns: Array.isArray(raw.columns) ? raw.columns.map((c) => String(c)) : [],
        rows: Array.isArray(raw.rows) ? raw.rows : [],
        total: Number(raw.total ?? 0),
        offset: Number(raw.offset ?? 0),
        limit: Number(raw.limit ?? 0),
        sortBy: raw.sort_by === null || raw.sort_by === undefined ? null : String(raw.sort_by),
        sortDir: raw.sort_dir === 'desc' ? 'desc' : 'asc',
    };
}
async function getCellDataSummary(notebookId, cellId, artifactUri) {
    const url = new URL(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/data/summary`, window.location.origin);
    url.searchParams.set('artifact_uri', artifactUri);
    const resp = await fetchWithTimeout(url.toString());
    if (!resp.ok) {
        throw new Error(`Failed to load column summary: ${resp.status}`);
    }
    const raw = await readJson(resp);
    const cols = Array.isArray(raw.columns) ? raw.columns : [];
    return cols.map((c) => ({
        name: String(c.name),
        dtype: String(c.dtype),
        nulls: Number(c.nulls ?? 0),
        distinct: Number(c.distinct ?? 0),
        min: c.min ?? null,
        max: c.max ?? null,
    }));
}
function cellDataExportUrl(notebookId, cellId, artifactUri, fmt, opts = {}) {
    const url = new URL(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/data/export`, window.location.origin);
    url.searchParams.set('artifact_uri', artifactUri);
    url.searchParams.set('fmt', fmt);
    applyDataQueryParams(url, opts);
    return url.toString();
}
/** The page behind a cell's HTML display output, for its sandboxed frame. */
function cellHtmlOutputUrl(notebookId, cellId, artifactUri) {
    const url = new URL(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/html`, window.location.origin);
    url.searchParams.set('artifact_uri', artifactUri);
    return url.toString();
}
async function listCellIterations(notebookId, cellId, variable) {
    const url = new URL(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/iterations`, window.location.origin);
    if (variable) {
        url.searchParams.set('variable', variable);
    }
    const resp = await fetchWithTimeout(url.toString());
    if (!resp.ok) {
        throw new Error(`Failed to list iterations: ${resp.status}`);
    }
    const raw = await readJson(resp);
    return {
        variable: raw.variable,
        iterations: raw.iterations.map((entry) => ({
            iteration: Number(entry.iteration),
            artifactUri: String(entry.artifact_uri),
            artifactId: String(entry.artifact_id),
            version: Number(entry.version),
            contentType: String(entry.content_type),
            byteSize: Number(entry.byte_size),
            rowCount: entry.row_count === null || entry.row_count === undefined ? null : Number(entry.row_count),
            createdAt: entry.created_at === null || entry.created_at === undefined
                ? null
                : Number(entry.created_at),
        })),
    };
}
/** A cell's stored checkpoints by run, newest first. */
async function listCellCheckpoints(notebookId, cellId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}/checkpoints`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list checkpoints');
    }
    const raw = await readJson(resp);
    return parseCheckpointRuns(raw.runs);
}
async function updateCellSource(notebookId, cellId, source) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ source }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to update cell: ${resp.status}`);
    }
    return readJson(resp);
}
async function addCell(notebookId, afterCellId, language, beforeCellId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            after_cell_id: afterCellId || null,
            ...(beforeCellId ? { before_cell_id: beforeCellId } : {}),
            ...(language ? { language } : {}),
        }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to add cell: ${resp.status}`);
    }
    return readJson(resp);
}
/**
 * Download the notebook's export. `GET /export` sends
 * `Content-Disposition: attachment`, so nothing is buffered in JS.
 */
function downloadExport(notebookId, format, appView = false) {
    const url = `${STRATA_BASE}/v1/notebooks/${notebookId}/export?fmt=${format}` +
        (appView ? '&app_view=1' : '');
    // window.open would flash a tab and window.location would navigate away.
    const link = document.createElement('a');
    link.href = url;
    link.rel = 'noopener';
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
}
async function removeCell(notebookId, cellId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/${cellId}`, {
        method: 'DELETE',
    });
    if (!resp.ok) {
        throw new Error(`Failed to remove cell: ${resp.status}`);
    }
    // Refreshed variant_groups + cells for the caller's variant cleanup.
    return resp.json().catch(() => null);
}
async function reorderCells(notebookId, cellIds) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/cells/reorder`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ cell_ids: cellIds }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to reorder cells: ${resp.status}`);
    }
}
async function updateNotebookMounts(notebookId, mounts) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/mounts`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mounts }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to update notebook mounts: ${resp.status}`);
    }
    return readJson(resp);
}
async function getConnectionSchema(notebookId, connectionName) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/connections/${encodeURIComponent(connectionName)}/schema`);
    if (!resp.ok) {
        let detail = '';
        try {
            detail = ((await readJson(resp)).detail ?? '').toString();
        }
        catch {
            /* no JSON body: report the status alone */
        }
        throw new Error(`Schema fetch failed: ${resp.status}${detail ? `: ${detail}` : ''}`);
    }
    return readJson(resp);
}
async function listNotebookConnections(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/connections`);
    if (!resp.ok) {
        throw new Error(`Failed to list notebook connections: ${resp.status}`);
    }
    const body = await readJson(resp);
    return body.connections ?? [];
}
async function updateNotebookConnections(notebookId, connections) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/connections`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ connections }),
    });
    if (!resp.ok) {
        let detail = '';
        try {
            detail = ((await readJson(resp)).detail ?? '').toString();
        }
        catch {
            // no JSON body: report the status alone
        }
        throw new Error(`Failed to update notebook connections: ${resp.status}${detail ? `: ${detail}` : ''}`);
    }
    return readJson(resp);
}
async function updateNotebookCatalogs(notebookId, catalogs) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/catalogs`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ catalogs }),
    });
    if (!resp.ok) {
        let detail = '';
        try {
            detail = ((await readJson(resp)).detail ?? '').toString();
        }
        catch {
            // no JSON body: report the status alone
        }
        throw new Error(`Failed to update notebook catalogs: ${resp.status}${detail ? `: ${detail}` : ''}`);
    }
    return readJson(resp);
}
async function updateNotebookAi(notebookId, settings) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/ai`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(settings),
    });
    if (!resp.ok) {
        let detail = '';
        try {
            detail = ((await readJson(resp)).detail ?? '').toString();
        }
        catch {
            // no JSON body: report the status alone
        }
        throw new Error(`Failed to update notebook AI settings: ${resp.status}${detail ? `: ${detail}` : ''}`);
    }
    return readJson(resp);
}
async function updateNotebookWorker(notebookId, worker) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/worker`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ worker }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to update notebook worker');
    }
    return readJson(resp);
}
async function updateNotebookTimeout(notebookId, timeout) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/timeout`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ timeout }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to update notebook timeout: ${resp.status}`);
    }
    return readJson(resp);
}
async function updateNotebookEnv(notebookId, env) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/env`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ env }),
    });
    if (!resp.ok) {
        throw new Error(`Failed to update notebook env: ${resp.status}`);
    }
    return readJson(resp);
}
async function refreshNotebookSecretManager(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/secret-manager/refresh`, { method: 'POST' });
    if (!resp.ok) {
        throw new Error(`Failed to refresh secret manager: ${resp.status}`);
    }
    return readJson(resp);
}
async function updateNotebookSecretManagerConfig(notebookId, config) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/secret-manager/config`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(config),
    });
    if (!resp.ok) {
        throw new Error(`Failed to update secret manager config: ${resp.status}`);
    }
    return readJson(resp);
}
async function listWorkers(notebookId, refresh = false) {
    const params = refresh ? '?refresh=true' : '';
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/workers${params}`);
    if (!resp.ok) {
        throw new Error(`Failed to list workers: ${resp.status}`);
    }
    return readJson(resp);
}
async function updateNotebookPythonVersion(notebookId, pythonVersion) {
    // 200 is a no-op (already at that version), 202 dispatches a job.
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/python-version`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ python_version: pythonVersion }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to update Python version');
    }
    return readJson(resp);
}
async function updateWorkers(notebookId, workers) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/workers`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ workers }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to update workers');
    }
    return readJson(resp);
}
async function listAdminNotebookWorkers(refresh = false) {
    const params = refresh ? '?refresh=true' : '';
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers${params}`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list admin notebook workers');
    }
    return readJson(resp);
}
async function updateAdminNotebookWorkers(workers) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ workers }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to update admin notebook workers');
    }
    return readJson(resp);
}
async function createAdminNotebookWorker(worker) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(worker),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to create admin notebook worker');
    }
    return readJson(resp);
}
async function replaceAdminNotebookWorker(workerName, worker) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers/${encodeURIComponent(workerName)}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(worker),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to replace admin notebook worker');
    }
    return readJson(resp);
}
async function patchAdminNotebookWorker(workerName, enabled) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers/${encodeURIComponent(workerName)}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to update admin notebook worker');
    }
    return readJson(resp);
}
async function deleteAdminNotebookWorker(workerName) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers/${encodeURIComponent(workerName)}`, {
        method: 'DELETE',
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to delete admin notebook worker');
    }
    return readJson(resp);
}
async function refreshAdminNotebookWorker(workerName) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/admin/notebook-workers/${encodeURIComponent(workerName)}/refresh`, {
        method: 'POST',
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to refresh admin notebook worker');
    }
    return readJson(resp);
}
// --- Dependency API -------------------------------------------------------
async function listDependencies(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/dependencies`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list dependencies');
    }
    return readJson(resp);
}
async function addDependency(notebookId, pkg) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'add', package: pkg }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to add dependency');
    }
    return readJson(resp);
}
// R env jobs use the same ``environment/jobs`` endpoint with an R ``action``.
async function initRenv(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'r_init' }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to initialise renv');
    }
    return readJson(resp);
}
async function addRPackage(notebookId, pkg) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'r_add', package: pkg }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to install R package');
    }
    return readJson(resp);
}
async function removeDependency(notebookId, pkg) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'remove', package: pkg }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to remove dependency');
    }
    return readJson(resp);
}
async function getEnvironmentStatus(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load notebook environment');
    }
    return readJson(resp);
}
async function getRPackages(notebookId) {
    // Separate from getEnvironmentStatus because it spawns Rscript (~1-2s).
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/r-packages`, {
        // Above the backend's own 30s subprocess timeout.
        timeoutMs: 45_000,
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to load R packages');
    }
    return readJson(resp);
}
async function syncEnvironment(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'sync' }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to sync notebook environment');
    }
    return readJson(resp);
}
async function exportRequirements(notebookId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/requirements.txt`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to export requirements.txt');
    }
    return resp.text();
}
async function importRequirements(notebookId, requirements) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'import', requirements }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to import requirements.txt');
    }
    return readJson(resp);
}
async function previewRequirementsImport(notebookId, requirements) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/requirements.txt/preview`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ requirements }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to preview requirements.txt import');
    }
    return readJson(resp);
}
async function importEnvironmentYaml(notebookId, environmentYaml) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/jobs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action: 'import', environment_yaml: environmentYaml }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to import environment.yaml');
    }
    return readJson(resp);
}
async function previewEnvironmentYamlImport(notebookId, environmentYaml) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${notebookId}/environment/environment.yaml/preview`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ environment_yaml: environmentYaml }),
    });
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to preview environment.yaml import');
    }
    return readJson(resp);
}
// --- Session management ---------------------------------------------------
async function listSessions() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/sessions`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to list sessions');
    }
    const data = await readJson(resp);
    return data.sessions ?? [];
}
async function getSession(sessionId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/sessions/${sessionId}`);
    if (!resp.ok) {
        await throwApiError(resp, 'Session not found');
    }
    return readJson(resp);
}
async function getLogs(query = {}) {
    const params = new URLSearchParams();
    if (query.since !== undefined)
        params.set('since', String(query.since));
    if (query.level)
        params.set('level', query.level);
    if (query.notebook)
        params.set('notebook', query.notebook);
    if (query.regex)
        params.set('regex', query.regex);
    if (query.limit !== undefined)
        params.set('limit', String(query.limit));
    const qs = params.toString();
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/logs${qs ? `?${qs}` : ''}`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to fetch logs');
    }
    const data = await readJson(resp);
    return { entries: data.entries ?? [], cursor: data.cursor ?? 0 };
}
async function getArtifactStats() {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/artifacts/stats`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to fetch artifact stats');
    }
    return readJson(resp);
}
async function getArtifacts(query = {}) {
    const params = new URLSearchParams();
    if (query.limit !== undefined)
        params.set('limit', String(query.limit));
    if (query.offset !== undefined)
        params.set('offset', String(query.offset));
    if (query.state)
        params.set('state', query.state);
    if (query.namePrefix)
        params.set('name_prefix', query.namePrefix);
    if (query.since !== undefined)
        params.set('since', String(query.since));
    if (query.sort)
        params.set('sort', query.sort);
    if (query.order)
        params.set('order', query.order);
    const qs = params.toString();
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/artifacts${qs ? `?${qs}` : ''}`);
    if (!resp.ok) {
        await throwApiError(resp, 'Failed to fetch artifacts');
    }
    const data = await readJson(resp);
    return {
        artifacts: data.artifacts ?? [],
        limit: data.limit ?? query.limit ?? 100,
        offset: data.offset ?? query.offset ?? 0,
    };
}
async function getNotebookStoreStats(sessionId) {
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${sessionId}/store/stats`);
    if (!resp.ok) {
        await throwApiError(resp, "Failed to fetch this notebook's store");
    }
    return readJson(resp);
}
async function getNotebookStoreArtifacts(sessionId, query = {}) {
    const params = new URLSearchParams();
    if (query.limit !== undefined)
        params.set('limit', String(query.limit));
    if (query.offset !== undefined)
        params.set('offset', String(query.offset));
    if (query.state)
        params.set('state', query.state);
    if (query.sort)
        params.set('sort', query.sort);
    if (query.order)
        params.set('order', query.order);
    const resp = await fetchWithTimeout(`${STRATA_BASE}/v1/notebooks/${sessionId}/store/artifacts?${params.toString()}`);
    if (!resp.ok) {
        await throwApiError(resp, "Failed to fetch this notebook's store");
    }
    return readJson(resp);
}
// --- Public API -----------------------------------------------------------
export function useStrata() {
    return {
        materialize,
        fetchStream,
        openNotebook,
        discoverNotebooks,
        listSamples,
        sampleThumbnailUrl,
        openSample,
        createNotebook,
        importNotebook,
        renameNotebook,
        deleteNotebook,
        deleteNotebookByPath,
        validateRecentNotebooks,
        getNotebookRuntimeConfig,
        getNotebookArtifacts,
        getRegistrySummary,
        setAlias,
        promoteArtifact,
        getPendingChanges,
        approvePending,
        rejectPending,
        getRegistryAudit,
        getLineage,
        getNotebookLineage,
        updateCellSource,
        addCell,
        removeCell,
        downloadExport,
        reorderCells,
        getCellData,
        getCellDataSummary,
        cellDataExportUrl,
        cellHtmlOutputUrl,
        listCellIterations,
        listCellCheckpoints,
        updateNotebookMounts,
        listNotebookConnections,
        updateNotebookConnections,
        updateNotebookCatalogs,
        updateNotebookAi,
        getConnectionSchema,
        updateNotebookWorker,
        updateNotebookTimeout,
        updateNotebookPythonVersion,
        updateNotebookEnv,
        refreshNotebookSecretManager,
        updateNotebookSecretManagerConfig,
        listWorkers,
        updateWorkers,
        listAdminNotebookWorkers,
        updateAdminNotebookWorkers,
        createAdminNotebookWorker,
        replaceAdminNotebookWorker,
        patchAdminNotebookWorker,
        deleteAdminNotebookWorker,
        refreshAdminNotebookWorker,
        listDependencies,
        addDependency,
        removeDependency,
        getEnvironmentStatus,
        getRPackages,
        initRenv,
        addRPackage,
        syncEnvironment,
        exportRequirements,
        previewRequirementsImport,
        importRequirements,
        previewEnvironmentYamlImport,
        importEnvironmentYaml,
        listSessions,
        getSession,
        getLogs,
        getArtifactStats,
        getArtifacts,
        getNotebookStoreStats,
        getNotebookStoreArtifacts,
    };
}
