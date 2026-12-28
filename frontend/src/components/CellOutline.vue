<script setup lang="ts">
import { PanelLeftClose, PanelLeftOpen } from '@lucide/vue'
import { computed, nextTick, onUnmounted, ref, watch } from 'vue'
import type { Cell, CellId } from '../types/notebook'
import { formatDuration } from '../utils/cacheBadge'
import { CELL_STATES } from '../utils/cellState'
import { outlineRows, type OutlineRow } from '../utils/outline'
import { scrollToCell } from '../utils/scrollToCell'

const props = defineProps<{ cells: Cell[]; scroller: HTMLElement | null }>()

const COLLAPSED_KEY = 'strata:outlineCollapsed'
/** Under this width the names would take room the code needs, until asked for. */
const ROOMY_PX = 1200

const rows = computed(() => outlineRows(props.cells))

function startsCollapsed(): boolean {
  try {
    const stored = localStorage.getItem(COLLAPSED_KEY)
    if (stored != null) return stored === '1'
  } catch {
    // Storage blocked: the width decides.
  }
  return window.innerWidth < ROOMY_PX
}
const collapsed = ref(startsCollapsed())

function toggle() {
  collapsed.value = !collapsed.value
  try {
    localStorage.setItem(COLLAPSED_KEY, collapsed.value ? '1' : '0')
  } catch {
    // Storage blocked: the choice lasts for this page.
  }
}

function describe(row: OutlineRow): string {
  if (row.prose) return row.label
  const parts = [row.label, CELL_STATES[row.state].label]
  if (row.runMs != null) parts.push(`took ${formatDuration(row.runMs)}`)
  return parts.join(', ')
}

const inView = ref(new Set<CellId>())
let observer: IntersectionObserver | null = null

watch(
  [() => props.scroller, () => props.cells.map((cell) => cell.id).join()],
  async () => {
    await nextTick()
    observer?.disconnect()
    inView.value = new Set()
    if (!props.scroller) return
    observer = new IntersectionObserver(
      (entries) => {
        const next = new Set(inView.value)
        for (const { target, isIntersecting } of entries) {
          const id = (target as HTMLElement).dataset.cellId
          if (!id) continue
          if (isIntersecting) next.add(id)
          else next.delete(id)
        }
        inView.value = next
      },
      { root: props.scroller },
    )
    for (const el of props.scroller.querySelectorAll('[data-testid="notebook-cell"]')) {
      observer.observe(el)
    }
  },
  { immediate: true },
)
onUnmounted(() => observer?.disconnect())
</script>

<template>
  <nav
    class="cell-outline"
    :class="{ collapsed }"
    aria-label="Outline"
    data-testid="notebook-outline"
  >
    <header class="outline-header">
      <span v-if="!collapsed" class="outline-title">Outline</span>
      <button
        type="button"
        class="outline-toggle"
        :aria-expanded="!collapsed"
        :aria-label="collapsed ? 'Show cell names' : 'Hide cell names'"
        :title="collapsed ? 'Show cell names' : 'Hide cell names'"
        @click="toggle"
      >
        <PanelLeftOpen v-if="collapsed" /><PanelLeftClose v-else />
      </button>
    </header>
    <ol class="outline-rows">
      <li v-for="row in rows" :key="row.id">
        <button
          type="button"
          class="outline-row"
          :class="[`state-${row.state}`, { prose: row.prose, 'in-view': inView.has(row.id) }]"
          :style="{ height: `${row.height}px` }"
          :aria-label="describe(row)"
          :title="describe(row)"
          @click="scrollToCell(row.id)"
        >
          <span class="outline-layer"></span>
          <template v-if="!collapsed">
            <span class="outline-label">{{ row.label }}</span>
            <template v-if="!row.prose">
              <span v-if="row.runMs != null" class="outline-time">{{
                formatDuration(row.runMs)
              }}</span>
              <!-- As the cell's own badge: nothing to say for one that is idle or current. -->
              <component
                :is="CELL_STATES[row.state].icon"
                v-if="row.state !== 'idle' && row.state !== 'ready'"
                class="outline-icon"
              />
            </template>
          </template>
        </button>
      </li>
    </ol>
  </nav>
</template>

<style scoped>
.cell-outline {
  width: 224px;
  flex-shrink: 0;
  display: flex;
  flex-direction: column;
  min-height: 0;
  padding: 16px 0 16px 16px;
}
.cell-outline.collapsed {
  width: 44px;
}

.outline-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  height: 28px;
  margin-bottom: 8px;
  flex-shrink: 0;
}
.outline-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--text-secondary);
}
.outline-toggle {
  display: grid;
  place-items: center;
  width: 28px;
  height: 28px;
  padding: 0;
  border: none;
  border-radius: var(--radius-control);
  background: none;
  color: var(--text-muted);
  font-size: 16px;
  cursor: pointer;
}
.outline-toggle:hover {
  background: var(--bg-hover);
  color: var(--text-primary);
}

.outline-rows {
  flex: 1;
  min-height: 0;
  margin: 0;
  padding: 0;
  overflow-y: auto;
  list-style: none;
  scrollbar-width: none;
}
.outline-row {
  display: flex;
  align-items: flex-start;
  gap: 8px;
  width: 100%;
  padding: 0 6px 0 0;
  border: none;
  border-radius: 0 var(--radius-control) var(--radius-control) 0;
  background: none;
  color: var(--text-muted);
  font-size: 13px;
  line-height: 28px;
  text-align: left;
  cursor: pointer;
}
.outline-row:hover {
  background: var(--bg-hover);
}
.outline-row:focus-visible {
  outline-offset: -2px;
}
.outline-row.in-view {
  color: var(--text-primary);
}

/* The core: layers touch, and a line of the page's own color parts them. */
.outline-layer {
  align-self: stretch;
  width: 12px;
  flex-shrink: 0;
  border-bottom: 1px solid var(--bg-base);
  background: var(--state);
  opacity: 0.5;
}
.collapsed .outline-layer {
  width: 20px;
}
.in-view .outline-layer {
  opacity: 0.9;
}
/* Nothing there yet, so the layer is only its outline. */
.state-idle .outline-layer,
.state-queued .outline-layer {
  background: none;
  border: 1px solid var(--border-strong);
}
/* Hatched, as a result that no longer matches its code. */
.state-stale .outline-layer {
  background: repeating-linear-gradient(135deg, var(--state) 0 3px, var(--state-tint) 3px 6px);
}
.state-running .outline-layer,
.state-dispatching .outline-layer {
  opacity: 1;
  animation: outline-pulse 1.4s ease-in-out infinite alternate;
}
@keyframes outline-pulse {
  to {
    opacity: 0.4;
  }
}

/* Prose parts the core into the sections it names. */
.prose .outline-layer {
  background: none;
  border: none;
}
.prose .outline-label {
  font-weight: 600;
  color: var(--text-primary);
}

.outline-label {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}
.outline-time {
  font-size: 12px;
  font-variant-numeric: tabular-nums;
  color: var(--text-muted);
}
.outline-icon {
  height: 28px;
  flex-shrink: 0;
  font-size: 11px;
  color: var(--state);
}

@media (max-width: 980px) {
  .cell-outline {
    display: none;
  }
}
</style>
