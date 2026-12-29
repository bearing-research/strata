<script setup lang="ts">
import { Database, Globe, Hexagon, X } from '@lucide/vue'
import { onBeforeUnmount, onMounted } from 'vue'
import { useNotebook } from '../stores/notebook'
import { doiUrl } from '../utils/lineage'

const { lineageOpen, lineageTitle, lineageRows, lineageLoading, lineageError, closeLineage } =
  useNotebook()

function onKeydown(event: KeyboardEvent) {
  if (lineageOpen.value && event.key === 'Escape') closeLineage()
}

onMounted(() => document.addEventListener('keydown', onKeydown))
// The open flag lives in the store; leaving the page must not leave the overlay up.
onBeforeUnmount(() => {
  document.removeEventListener('keydown', onKeydown)
  closeLineage()
})

function formatMs(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)}ms`
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`
  return `${Math.round(ms / 60_000)}m`
}
</script>

<template>
  <div v-if="lineageOpen" class="lineage-overlay" @click.self="closeLineage">
    <div class="lineage-modal" role="dialog" aria-modal="true">
      <header class="lineage-header">
        <span class="lineage-title">Lineage · {{ lineageTitle }}</span>
        <button class="lineage-close" aria-label="Close" @click="closeLineage"><X /></button>
      </header>
      <div class="lineage-body">
        <div v-if="lineageLoading" class="lineage-muted">Loading…</div>
        <div v-else-if="lineageError" class="lineage-error">{{ lineageError }}</div>
        <div v-else-if="!lineageRows.length" class="lineage-muted">No lineage recorded.</div>
        <div v-else class="lineage-tree">
          <div
            v-for="(row, i) in lineageRows"
            :key="`${row.uri}:${i}`"
            class="lineage-row"
            :style="{ paddingLeft: row.depth * 18 + 'px' }"
          >
            <span class="branch">{{ row.depth === 0 ? '' : '└─' }}</span>
            <span class="ltype" :class="row.type"
              ><Database v-if="row.type === 'table'" /><Globe
                v-else-if="row.type === 'fetch' || row.type === 'mount'" /><Hexagon v-else
            /></span>
            <span class="llabel">{{ row.label }}</span>
            <a
              v-if="row.doi"
              class="ldoi"
              :href="doiUrl(row.doi)"
              target="_blank"
              rel="noopener noreferrer"
              title="The dataset this is from"
              >doi:{{ row.doi }}</a
            >
            <span v-if="row.version != null" class="lver">v{{ row.version }}</span>
            <!-- Only when recorded; solo notebooks would show a column of dashes. -->
            <span v-if="row.principal" class="lmeta lwho">{{ row.principal }}</span>
            <span v-if="row.buildEnv" class="lmeta lenv">{{ row.buildEnv }}</span>
            <span v-if="row.buildDurationMs > 0" class="lmeta lcost">{{
              formatMs(row.buildDurationMs)
            }}</span>
            <!-- Abbreviated digest (full in the title), for comparing cache misses. -->
            <span v-if="row.envHash" class="lmeta lenvhash" :title="row.envHash"
              >env:{{ row.envHash.slice(0, 8) }}</span
            >
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<style scoped>
.lmeta {
  margin-left: 8px;
  font-size: 11px;
  opacity: 0.72;
  white-space: nowrap;
}
.lwho {
  font-weight: 500;
}
.lenv {
  font-family: var(--font-mono);
}
.lcost {
  opacity: 0.55;
}
.lenvhash {
  font-family: var(--font-mono);
  opacity: 0.5;
}
.lineage-overlay {
  position: fixed;
  inset: 0;
  background: rgba(0, 0, 0, 0.35);
  display: flex;
  align-items: center;
  justify-content: center;
  z-index: 3000;
}
.lineage-modal {
  background: var(--bg-elevated);
  border: 1px solid var(--border-subtle);
  border-radius: 8px;
  min-width: 420px;
  max-width: 680px;
  max-height: 70vh;
  display: flex;
  flex-direction: column;
  box-shadow: var(--shadow-modal);
}
.lineage-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 10px 14px;
  border-bottom: 1px solid var(--border-subtle);
}
.lineage-title {
  font-weight: 600;
  color: var(--text-primary);
}
.lineage-close {
  background: none;
  border: none;
  cursor: pointer;
  font-size: 14px;
  color: var(--text-muted);
}
.lineage-body {
  padding: 12px 14px;
  overflow: auto;
}
.lineage-tree {
  font-family: var(--font-mono);
  font-size: 12px;
}
.lineage-row {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 2px 0;
}
.branch {
  color: var(--text-muted);
}
.ltype.table {
  color: var(--accent-warning, #d4a017);
}
.ltype.artifact {
  color: var(--accent-primary, #3b82f6);
}
.ltype.fetch,
.ltype.mount {
  color: var(--accent-success, #40a02b);
}
.llabel {
  color: var(--text-primary);
  /* A download address has no spaces to break at. */
  overflow-wrap: anywhere;
}
.ldoi {
  margin-left: 8px;
  color: var(--accent-primary, #3b82f6);
  white-space: nowrap;
}
.lver {
  color: var(--text-muted);
}
.lineage-muted {
  color: var(--text-muted);
}
.lineage-error {
  color: var(--accent-danger, #c0392b);
}
</style>
