<script setup lang="ts">
import { ArrowLeft } from '@lucide/vue'
import { computed, defineAsyncComponent, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { useRoute } from 'vue-router'
import { useNotebook } from '../stores/notebook'
import WidgetCell from '../components/WidgetCell.vue'
import DataTable from '../components/DataTable.vue'
import HtmlOutput from '../components/HtmlOutput.vue'
import { appCells as shownInApp } from '../utils/appCells'
import { parseArtifactRef } from '../utils/artifactRef'
import { renderMarkdownToHtml } from '../utils/markdown'
import { provenanceLine } from '../utils/provenanceLine'
import type { Cell, CellOutput } from '../types/notebook'

const LineageModal = defineAsyncComponent(() => import('../components/LineageModal.vue'))

/**
 * Read-only app view: widget panels and display outputs, no editor or DAG.
 * The WS connects with `?role=viewer`, so the server rejects mutations.
 */
const props = defineProps<{ sessionId: string }>()
const {
  notebook,
  orderedCells,
  openBySessionId,
  cleanupWebSocket,
  setViewerMode,
  openLineageAction,
  toasts,
  dismissToast,
} = useNotebook()

const loading = ref(true)
const error = ref<string | null>(null)

// Embed mode (`/app/:id?embed=1`): no title or Edit link, and the content
// height is posted to the host frame for sizing. Only the height travels, so a
// `*` target origin is safe.
const route = useRoute()
const isEmbed = computed(() => route.query.embed === '1')
const rootEl = ref<HTMLElement | null>(null)
let resizeObserver: ResizeObserver | null = null

function postHeight() {
  if (!isEmbed.value || window.parent === window) return
  const height = Math.ceil(rootEl.value?.scrollHeight ?? document.body.scrollHeight)
  window.parent.postMessage(
    { type: 'strata:embed:resize', sessionId: props.sessionId, height },
    '*',
  )
}

onMounted(async () => {
  cleanupWebSocket() // drop any editor connection so we reconnect read-only
  setViewerMode(true)
  try {
    await openBySessionId(props.sessionId)
  } catch (e) {
    error.value = (e as Error).message || 'Failed to open notebook'
  } finally {
    loading.value = false
  }
  if (isEmbed.value) {
    await nextTick()
    resizeObserver = new ResizeObserver(() => postHeight())
    if (rootEl.value) resizeObserver.observe(rootEl.value)
    postHeight()
  }
})

onUnmounted(() => {
  setViewerMode(false)
  cleanupWebSocket()
  resizeObserver?.disconnect()
})

const notebookName = computed(() => notebook.name || 'Notebook')

const appCells = computed(() => shownInApp(orderedCells.value))

function cellTitle(cell: Cell): string {
  return cell.annotations?.name || ''
}

// One line per cell: its outputs are one run's, so they share how they were got.
function cellProvenance(cell: Cell): string {
  return provenanceLine(cell.output?.computedAt, cell.lastGot, (epochSeconds) =>
    new Date(epochSeconds * 1000).toLocaleString(undefined, {
      dateStyle: 'medium',
      timeStyle: 'short',
    }),
  )
}

function lineageRef(cell: Cell) {
  return cell.output?.artifactUri ? parseArtifactRef(cell.output.artifactUri) : null
}

function openLineage(cell: Cell) {
  const ref = lineageRef(cell)
  if (ref) {
    void openLineageAction(ref.id, ref.version, cellTitle(cell) || cell.id, props.sessionId)
  }
}

// A preview row arrives as a column-keyed dict; DataTable wants positional rows.
function outputRows(output: CellOutput): unknown[][] {
  const cols = output.columns ?? []
  return (output.rows ?? []).map((row) => cols.map((c) => (row as Record<string, unknown>)[c]))
}
</script>

<template>
  <div ref="rootEl" class="app-view" :class="{ embed: isEmbed }">
    <header v-if="!isEmbed" class="app-header">
      <h1>{{ notebookName }}</h1>
      <router-link class="edit-link" :to="`/notebook/${sessionId}`"><ArrowLeft /> Edit</router-link>
    </header>

    <div v-if="loading" class="app-status">Loading…</div>
    <div v-else-if="error" class="app-status error">{{ error }}</div>
    <div v-else-if="!appCells.length" class="app-status">
      This notebook has no widgets or outputs to display yet.
    </div>

    <div v-else class="app-body">
      <section v-for="cell in appCells" :key="cell.id" class="app-cell">
        <h2 v-if="cellTitle(cell)" class="app-cell-title">{{ cellTitle(cell) }}</h2>

        <!-- Widget control panel (interactive) -->
        <WidgetCell v-if="cell.language === 'widget'" :cell="cell" read-only />

        <!-- Markdown prose -->
        <div
          v-else-if="cell.language === 'markdown'"
          class="app-markdown"
          v-html="renderMarkdownToHtml(cell.source)"
        ></div>

        <!-- Display outputs -->
        <template v-else>
          <!-- A control moved, or the cell changed, since this ran. -->
          <p v-if="cell.status === 'stale'" class="app-stale" data-testid="app-stale">
            Out of date: these outputs are from an earlier run.
          </p>
          <div
            v-for="(output, i) in cell.displayOutputs || []"
            :key="i"
            class="app-output"
            :class="{ stale: cell.status === 'stale' }"
          >
            <DataTable
              v-if="output.contentType === 'arrow/ipc' && output.columns?.length"
              :notebook-id="sessionId"
              :cell-id="cell.id"
              :artifact-uri="output.artifactUri || ''"
              :columns="output.columns"
              :preview-rows="outputRows(output)"
              :total="output.rowCount ?? output.rows?.length ?? 0"
            />
            <img
              v-else-if="output.contentType === 'image/png' && output.inlineDataUrl"
              :src="output.inlineDataUrl"
              alt="output"
              class="app-image"
            />
            <div
              v-else-if="output.contentType === 'text/markdown' && output.markdownText"
              class="app-markdown"
              v-html="renderMarkdownToHtml(output.markdownText)"
            ></div>
            <HtmlOutput
              v-else-if="output.contentType === 'text/html' && output.artifactUri"
              :notebook-id="sessionId"
              :cell-id="cell.id"
              :artifact-uri="output.artifactUri"
            />
            <pre v-else-if="output.scalar !== undefined" class="app-scalar">{{
              output.scalar
            }}</pre>
          </div>
          <p v-if="cellProvenance(cell)" class="app-provenance" data-testid="app-provenance">
            {{ cellProvenance(cell) }}
            <template v-if="lineageRef(cell)">
              ·
              <button
                type="button"
                class="app-provenance-link"
                data-testid="app-lineage"
                @click="openLineage(cell)"
              >
                lineage
              </button>
            </template>
          </p>
        </template>
      </section>
    </div>

    <LineageModal />

    <!-- A refused change (the viewer connection is read-only) says so. -->
    <div class="toast-stack">
      <div
        v-for="t in toasts"
        :key="t.id"
        class="toast"
        :class="t.kind"
        @click="dismissToast(t.id)"
      >
        {{ t.message }}
      </div>
    </div>
  </div>
</template>

<style scoped>
.app-view {
  max-width: 900px;
  margin: 0 auto;
  padding: 24px 20px 64px;
}
/* In a host iframe: tighter padding, and the host's background shows through. */
.app-view.embed {
  padding: 12px 14px;
  max-width: none;
  background: transparent;
}
.app-header {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  border-bottom: 1px solid var(--border);
  padding-bottom: 12px;
  margin-bottom: 24px;
}
.app-provenance {
  margin: 6px 0 0;
  font-size: 12px;
  color: var(--text-muted);
}
.app-provenance-link {
  padding: 0;
  border: none;
  background: none;
  color: inherit;
  font: inherit;
  text-decoration: underline;
  cursor: pointer;
}
.app-provenance-link:hover {
  color: var(--accent-primary);
}
.app-header h1 {
  font-size: 26px;
  font-weight: 600;
  letter-spacing: -0.02em;
  color: var(--text-primary);
}
.edit-link {
  color: var(--text-muted);
  text-decoration: none;
  font-size: 13px;
}
.edit-link:hover {
  color: var(--accent-primary);
}
.app-status {
  color: var(--text-muted);
  padding: 40px 0;
  text-align: center;
}
.app-status.error {
  color: var(--accent-danger);
}
.app-cell {
  margin-bottom: 28px;
}
.app-cell-title {
  font-size: 15px;
  font-weight: 600;
  color: var(--text-primary);
  margin-bottom: 10px;
}
/* On a page of its own, not inside a cell, a table is its own panel. */
.app-output :deep(.data-table) {
  padding: 10px 0;
  border: 1px solid var(--border);
  border-radius: var(--radius-panel);
}
.app-output :deep(.data-table table) {
  min-width: 100%;
}
.app-output :deep(.data-table-toolbar),
.app-output :deep(.filter-form),
.app-output :deep(.filter-chips) {
  padding-inline: 12px;
}
.app-image {
  max-width: 100%;
  display: block;
}
.app-scalar {
  font-family: var(--font-mono);
  font-size: 13px;
  color: var(--text-primary);
  white-space: pre-wrap;
}
.app-markdown {
  max-width: 72ch;
  color: var(--text-primary);
  font-size: 15px;
  line-height: 1.6;
}
.app-markdown :deep(:is(h1, h2, h3, h4, h5, h6)) {
  margin: 1em 0 0.3em;
  font-weight: 600;
  line-height: 1.3;
}
.app-markdown :deep(> :first-child) {
  margin-top: 0;
}
.app-markdown :deep(:is(p, ul, ol, blockquote, pre, table)) {
  margin: 0.5em 0;
}
.app-markdown :deep(:is(ul, ol)) {
  padding-inline-start: 1.6em;
}
.app-markdown :deep(h1) {
  font-size: 24px;
  letter-spacing: -0.02em;
}
.app-markdown :deep(h2) {
  font-size: 20px;
}
.app-markdown :deep(h3) {
  font-size: 16px;
}
.app-stale {
  margin: 0 0 6px;
  font-size: 12px;
  color: var(--state-stale);
}
.app-output.stale {
  opacity: 0.55;
}
/* Toasts, a refused change among them, as the editor shows them. */
.toast-stack {
  position: fixed;
  bottom: 16px;
  right: 16px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  z-index: 2000;
}
.toast {
  padding: 8px 14px;
  border-radius: 6px;
  font-size: 13px;
  cursor: pointer;
  min-width: 220px;
  max-width: 360px;
  box-shadow: var(--shadow-float);
  background: var(--bg-elevated);
  border: 1px solid var(--border-subtle);
}
.toast.success {
  background: var(--tint-success, #e6f4ea);
  color: var(--text-primary);
}
.toast.error {
  background: var(--tint-danger, #fdecea);
  color: var(--text-primary);
}
.toast.info {
  background: var(--tint-primary, #e8f0fe);
  color: var(--accent-primary, #1a56db);
}
</style>
