<script setup lang="ts">
import { ChevronDown, ChevronRight } from '@lucide/vue'
import { computed, ref } from 'vue'
import { useNotebook } from '../stores/notebook'
import type { Cell, CellId } from '../types/notebook'
import { noteHeading, notePreview } from '../utils/notePreview'
import { scrollToCell } from '../utils/scrollToCell'

const { orderedCells } = useNotebook()

interface NoteCard {
  id: CellId
  title: string
  preview: string
}

function cardFor(cell: Cell): NoteCard {
  // Title: ``# name`` annotation, then the first heading, then the cell ID prefix.
  const annotationName = cell.annotations?.name ?? null
  const headingName = noteHeading(cell.source)
  const title = annotationName || headingName || cell.id.slice(0, 8)
  const preview = notePreview(cell.source) || '(empty)'
  return { id: cell.id, title, preview }
}

const noteCards = computed<NoteCard[]>(() =>
  orderedCells.value.filter((c) => c.language === 'markdown').map(cardFor),
)

const collapsed = ref(false)
</script>

<template>
  <aside class="notes-panel" :class="{ collapsed }" data-testid="notes-panel">
    <header class="notes-panel-header" @click="collapsed = !collapsed">
      <span class="notes-panel-title">Notes</span>
      <span class="notes-panel-count">{{ noteCards.length }}</span>
      <span class="notes-panel-chevron"
        ><ChevronRight v-if="collapsed" /><ChevronDown v-else
      /></span>
    </header>
    <div v-if="!collapsed" class="notes-panel-body">
      <div v-if="noteCards.length === 0" class="notes-panel-empty">No markdown cells</div>
      <button
        v-for="card in noteCards"
        :key="card.id"
        class="note-card"
        type="button"
        :title="card.preview"
        @click="scrollToCell(card.id)"
      >
        <div class="note-card-title">{{ card.title }}</div>
        <div class="note-card-preview">{{ card.preview }}</div>
      </button>
    </div>
  </aside>
</template>

<style scoped>
.notes-panel {
  width: 240px;
  flex-shrink: 0;
  border-left: 1px solid var(--border-subtle);
  display: flex;
  flex-direction: column;
  overflow: hidden;
  font-size: 12px;
}
.notes-panel.collapsed {
  width: 32px;
}
.notes-panel-header {
  display: flex;
  align-items: center;
  gap: 8px;
  height: 36px;
  flex-shrink: 0;
  padding: 0 12px;
  cursor: pointer;
  user-select: none;
  border-bottom: 1px solid var(--border-subtle);
  font-weight: 600;
  font-size: 13px;
  color: var(--text-secondary);
}
.notes-panel-header:hover {
  color: var(--text-primary);
}
.notes-panel-title {
  flex: 1;
}
.notes-panel.collapsed .notes-panel-title,
.notes-panel.collapsed .notes-panel-count {
  display: none;
}
.notes-panel-count {
  background: var(--bg-pressed);
  color: var(--text-secondary);
  padding: 1px 6px;
  border-radius: 8px;
  font-size: 11px;
}
.notes-panel-chevron {
  color: var(--text-muted);
  font-size: 11px;
}
.notes-panel-body {
  flex: 1;
  overflow-y: auto;
  padding: 8px;
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.notes-panel-empty {
  color: var(--text-muted);
  font-style: italic;
  padding: 12px 4px;
  text-align: center;
}
.note-card {
  text-align: left;
  background: var(--bg-elevated);
  border: 1px solid var(--border-subtle);
  border-radius: 6px;
  padding: 8px 10px;
  cursor: pointer;
  color: inherit;
  font: inherit;
  display: flex;
  flex-direction: column;
  gap: 4px;
  transition:
    border-color 0.12s ease,
    background-color 0.12s ease;
}
.note-card:hover {
  border-color: var(--accent-primary);
  background: var(--tint-primary);
}
.note-card-title {
  font-weight: 500;
  font-size: 12px;
  color: var(--text-primary);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.note-card-preview {
  color: var(--text-muted);
  font-size: 11px;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
</style>
