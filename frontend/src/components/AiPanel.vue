<script setup lang="ts">
import { ChevronDown, ChevronUp } from '@lucide/vue'
import { computed, ref, watch } from 'vue'
import { useNotebook } from '../stores/notebook'
import {
  type AiDraft,
  aiDraftProblem,
  draftToRequest,
  settingsToDraft,
  trimDraft,
} from '../utils/aiDraft'

const { notebook, connected, updateNotebookAiAction } = useNotebook()
const showPanel = ref(false)
const draft = ref<AiDraft>(settingsToDraft(notebook.ai))
// What the draft was made from: it is edited when it no longer gives it back.
const baseline = ref(JSON.stringify(trimDraft(draft.value)))
const saving = ref(false)
const saveError = ref<string | null>(null)

function reset() {
  draft.value = settingsToDraft(notebook.ai)
  baseline.value = JSON.stringify(trimDraft(draft.value))
  saveError.value = null
}

const dirty = computed(() => JSON.stringify(trimDraft(draft.value)) !== baseline.value)
// Settings that change under a draft nobody has touched (the notebook loading, a save
// from another tab) replace it; another notebook replaces it whatever it holds.
watch(
  () => JSON.stringify(notebook.ai),
  () => {
    if (!dirty.value) reset()
  },
  { immediate: true },
)
watch(() => notebook.id, reset)

const problem = computed(() => aiDraftProblem(draft.value))
const canSave = computed(() => connected.value && dirty.value && !saving.value && !problem.value)
const summary = computed(() => notebook.ai.model ?? (notebook.ai.baseUrl ? 'custom' : 'default'))

async function save() {
  saving.value = true
  saveError.value = null
  try {
    await updateNotebookAiAction(draftToRequest(draft.value))
    reset()
  } catch (err) {
    saveError.value = err instanceof Error ? err.message : String(err)
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <div class="ai-panel">
    <button class="ai-toggle" @click="showPanel = !showPanel">
      AI
      <span class="ai-label">{{ summary }}</span>
      <span class="toggle-icon"><ChevronUp v-if="showPanel" /><ChevronDown v-else /></span>
    </button>

    <div v-if="showPanel" class="ai-content">
      <p class="ai-copy">
        The provider prompt cells call, saved under <code>[ai]</code> in <code>notebook.toml</code>.
        Leave a field empty for the default: the provider your key picks, or the server's. A cell's
        <code># @model</code> still wins.
      </p>
      <p class="ai-copy">
        Keys are not saved here: set <code>ANTHROPIC_API_KEY</code>, <code>OPENAI_API_KEY</code> or
        <code>STRATA_AI_API_KEY</code> in the Runtime panel's env. A server on this machine (an
        <code>http://localhost</code> base URL, such as Ollama) needs none.
      </p>
      <p v-if="notebook.ai.apiKeySet" class="ai-note">
        <code>notebook.toml</code> also holds an <code>api_key</code> under <code>[ai]</code>. It is
        kept, and wins over the Runtime panel's; remove it by hand to use that one.
      </p>
      <label class="ai-field">
        <span class="ai-field-label">Base URL</span>
        <input
          v-model="draft.baseUrl"
          placeholder="http://localhost:11434/v1"
          :disabled="!connected"
        />
      </label>
      <label class="ai-field">
        <span class="ai-field-label">Default model</span>
        <input v-model="draft.model" placeholder="llama3" :disabled="!connected" />
      </label>
      <label class="ai-field">
        <span class="ai-field-label">Timeout (seconds)</span>
        <input
          v-model="draft.timeoutSeconds"
          inputmode="decimal"
          placeholder="60"
          :disabled="!connected"
        />
      </label>
      <p v-if="problem" class="ai-error">{{ problem }}</p>
      <div class="ai-actions">
        <button class="ai-small-btn" :disabled="!dirty || saving" @click="reset">Reset</button>
        <button class="ai-save-btn" :disabled="!canSave" @click="save">
          {{ saving ? 'Saving…' : 'Save' }}
        </button>
      </div>
      <p v-if="saveError" class="ai-error">{{ saveError }}</p>
    </div>
  </div>
</template>

<style scoped>
.ai-panel {
  margin-top: 12px;
  border-top: 1px solid var(--border-subtle);
  padding-top: 8px;
}

.ai-toggle {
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

.ai-toggle:hover {
  color: var(--text-primary);
}

.ai-label {
  background: var(--bg-input);
  color: var(--accent-primary);
  padding: 1px 6px;
  border-radius: 8px;
  font-size: 11px;
  font-weight: 600;
  text-transform: none;
  letter-spacing: 0;
  max-width: 50%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.toggle-icon {
  margin-left: auto;
  font-size: 10px;
}

.ai-content {
  margin-top: 8px;
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.ai-copy,
.ai-note {
  font-size: 12px;
  color: var(--text-muted);
  line-height: 1.4;
  margin: 0;
}

.ai-note {
  color: var(--accent-warning, #b58400);
}

.ai-copy code,
.ai-note code {
  background: var(--bg-input);
  padding: 1px 4px;
  border-radius: 3px;
  font-size: 11px;
}

.ai-field {
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.ai-field-label {
  font-size: 11px;
  color: var(--text-secondary);
}

.ai-field input {
  min-width: 0;
  padding: 4px 8px;
  font-size: 12px;
  font-family: var(--font-mono, monospace);
  border: 1px solid var(--border-subtle);
  border-radius: 4px;
  background: var(--bg-input);
  color: var(--text-primary);
}

.ai-actions {
  display: flex;
  justify-content: flex-end;
  gap: 6px;
}

.ai-small-btn,
.ai-save-btn {
  padding: 5px 10px;
  font-size: 12px;
  border-radius: 4px;
  border: 1px solid var(--border-strong, var(--border-subtle));
  cursor: pointer;
  background: var(--bg-input);
  color: var(--text-primary);
}

.ai-save-btn {
  background: var(--accent-primary, #4a90e2);
  color: #fff;
  border-color: transparent;
}

.ai-small-btn:disabled,
.ai-save-btn:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.ai-error {
  font-size: 11px;
  color: var(--accent-danger);
  margin: 0;
}
</style>
