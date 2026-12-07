<script setup lang="ts">
import { ChevronDown, ChevronUp } from '@lucide/vue'
import { computed, ref, watch } from 'vue'
import { useNotebook } from '../stores/notebook'
import {
  type CatalogDraft,
  catalogProblem,
  catalogsToDrafts,
  draftsToCatalogs,
  isSecretProperty,
} from '../utils/catalogDraft'

const { notebook, connected, serviceMode, updateNotebookCatalogsAction } = useNotebook()
const showPanel = ref(false)
const drafts = ref<CatalogDraft[]>([])
// What the drafts were made from: they are edited when they no longer give it back.
const baseline = ref('{}')
const saving = ref(false)
const saveError = ref<string | null>(null)

function reset() {
  drafts.value = catalogsToDrafts(notebook.catalogs)
  baseline.value = JSON.stringify(notebook.catalogs)
  saveError.value = null
}

const dirty = computed(() => JSON.stringify(draftsToCatalogs(drafts.value)) !== baseline.value)
// Catalogs that change under drafts nobody has touched (the notebook loading, a save
// from another tab) replace them; another notebook replaces them whatever they hold.
watch(
  () => JSON.stringify(notebook.catalogs),
  () => {
    if (!dirty.value) reset()
  },
  { immediate: true },
)
watch(() => notebook.id, reset)

const problems = computed(() => drafts.value.map((d) => catalogProblem(d, drafts.value)))
const canSave = computed(
  () => connected.value && dirty.value && !saving.value && problems.value.every((p) => !p),
)

function addCatalog() {
  drafts.value.push({ name: '', properties: [{ key: 'type', value: '' }] })
}

async function save() {
  saving.value = true
  saveError.value = null
  try {
    await updateNotebookCatalogsAction(draftsToCatalogs(drafts.value))
    reset()
  } catch (err) {
    saveError.value = err instanceof Error ? err.message : String(err)
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <div class="catalogs-panel">
    <button class="catalogs-toggle" @click="showPanel = !showPanel">
      Catalogs
      <span class="catalog-count">{{ Object.keys(notebook.catalogs).length }}</span>
      <span class="toggle-icon"><ChevronUp v-if="showPanel" /><ChevronDown v-else /></span>
    </button>

    <div v-if="showPanel" class="catalogs-content">
      <p class="catalogs-copy">
        Iceberg catalogs a DuckDB connection attaches with <code>catalog = "&lt;name&gt;"</code>,
        read as <code>&lt;name&gt;.namespace.table</code>. Properties are PyIceberg's; name a server
        credential with <code>strata_credential</code> rather than writing a secret here.
      </p>
      <p v-if="serviceMode" class="catalogs-note">
        This server reads only the catalogs it configures; these apply on a personal server.
      </p>
      <p v-if="drafts.length === 0" class="catalogs-empty">No catalogs.</p>
      <div
        v-for="(draft, i) in drafts"
        :key="i"
        class="catalog-row"
        :class="{ 'has-error': problems[i] }"
      >
        <div class="catalog-row-header">
          <input
            v-model="draft.name"
            class="catalog-name-input"
            placeholder="name (lake)"
            :disabled="!connected"
          />
          <button
            class="catalog-remove-btn"
            title="Remove catalog"
            :disabled="!connected"
            @click="drafts.splice(i, 1)"
          >
            ×
          </button>
        </div>
        <div v-for="(prop, j) in draft.properties" :key="j" class="catalog-prop">
          <input
            v-model="prop.key"
            placeholder="property (type, uri, glue.id)"
            :disabled="!connected"
          />
          <input
            v-model="prop.value"
            placeholder="value"
            :class="{
              'literal-secret': prop.value.trim() && isSecretProperty(prop.key, prop.value),
            }"
            :disabled="!connected"
          />
          <button
            class="catalog-remove-btn"
            title="Remove property"
            :disabled="!connected"
            @click="draft.properties.splice(j, 1)"
          >
            ×
          </button>
        </div>
        <button
          class="catalog-small-btn"
          :disabled="!connected"
          @click="draft.properties.push({ key: '', value: '' })"
        >
          + Property
        </button>
        <p v-if="problems[i]" class="catalogs-error">{{ problems[i] }}</p>
      </div>
      <div class="catalogs-actions">
        <button class="catalog-small-btn" :disabled="!connected" @click="addCatalog">
          + Catalog
        </button>
        <div class="catalogs-actions-right">
          <button class="catalog-small-btn" :disabled="!dirty || saving" @click="reset">
            Reset
          </button>
          <button class="catalog-save-btn" :disabled="!canSave" @click="save">
            {{ saving ? 'Saving…' : 'Save' }}
          </button>
        </div>
      </div>
      <p v-if="saveError" class="catalogs-error">{{ saveError }}</p>
    </div>
  </div>
</template>

<style scoped>
.catalogs-panel {
  margin-top: 12px;
  border-top: 1px solid var(--border-subtle);
  padding-top: 8px;
}

.catalogs-toggle {
  display: flex;
  align-items: center;
  gap: 6px;
  width: 100%;
  background: none;
  border: none;
  color: var(--text-secondary);
  font-size: 12px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.5px;
  cursor: pointer;
  padding: 4px 0;
}

.catalogs-toggle:hover {
  color: var(--text-primary);
}

.catalog-count {
  background: var(--bg-input);
  color: var(--accent-primary);
  padding: 1px 6px;
  border-radius: 8px;
  font-size: 11px;
  font-weight: 600;
}

.toggle-icon {
  margin-left: auto;
  font-size: 10px;
}

.catalogs-content {
  margin-top: 8px;
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.catalogs-copy,
.catalogs-note,
.catalogs-empty {
  font-size: 12px;
  color: var(--text-muted);
  line-height: 1.4;
  margin: 0;
}

.catalogs-note {
  color: var(--accent-warning, #b58400);
}

.catalogs-copy code {
  background: var(--bg-input);
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
}

.catalog-row {
  border: 1px solid var(--border-subtle);
  border-radius: 6px;
  padding: 8px;
  background: var(--bg-elevated);
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.catalog-row.has-error {
  border-color: var(--accent-danger);
}

.catalog-row-header,
.catalog-prop {
  display: flex;
  gap: 6px;
  align-items: center;
}

.catalog-row input {
  flex: 1;
  min-width: 0;
  padding: 4px 8px;
  font-size: 12px;
  font-family: var(--font-mono, monospace);
  border: 1px solid var(--border-subtle);
  border-radius: 4px;
  background: var(--bg-input);
  color: var(--text-primary);
}

.catalog-row input.literal-secret {
  border-color: var(--accent-warning, #f39c12);
  background: var(--tint-warning);
}

.catalog-remove-btn {
  width: 24px;
  height: 24px;
  border: none;
  background: transparent;
  color: var(--text-muted);
  cursor: pointer;
  font-size: 16px;
  line-height: 1;
}

.catalog-remove-btn:hover:not(:disabled) {
  color: var(--accent-danger);
}

.catalogs-actions {
  display: flex;
  justify-content: space-between;
  gap: 8px;
}

.catalogs-actions-right {
  display: flex;
  gap: 6px;
}

.catalog-small-btn,
.catalog-save-btn {
  align-self: flex-start;
  padding: 5px 10px;
  font-size: 12px;
  border-radius: 4px;
  border: 1px solid var(--border-strong, var(--border-subtle));
  cursor: pointer;
  background: var(--bg-input);
  color: var(--text-primary);
}

.catalog-save-btn {
  background: var(--accent-primary, #4a90e2);
  color: #fff;
  border-color: transparent;
}

.catalog-small-btn:disabled,
.catalog-save-btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.catalogs-error {
  font-size: 11px;
  color: var(--accent-danger);
  margin: 0;
}
</style>
