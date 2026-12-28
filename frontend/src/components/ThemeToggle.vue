<script setup lang="ts">
import { Moon, Sun, SunMoon } from '@lucide/vue'
import { computed } from 'vue'
import { useTheme } from '../composables/useTheme'

const { mode, cycleMode } = useTheme()

// The icon shows the current mode; the title names the next one.
const icon = computed(() => {
  if (mode.value === 'system') return SunMoon
  if (mode.value === 'light') return Sun
  return Moon
})

const label = computed(() => {
  if (mode.value === 'system') return 'Theme: system'
  if (mode.value === 'light') return 'Theme: light'
  return 'Theme: dark'
})

const nextLabel = computed(() => {
  if (mode.value === 'system') return 'Switch to light mode'
  if (mode.value === 'light') return 'Switch to dark mode'
  return 'Switch to system preference'
})
</script>

<template>
  <button
    type="button"
    class="theme-toggle"
    :title="`${label}. ${nextLabel}`"
    :aria-label="nextLabel"
    @click="cycleMode"
  >
    <span class="theme-toggle-icon" aria-hidden="true"><component :is="icon" /></span>
  </button>
</template>

<style scoped>
.theme-toggle {
  background: none;
  border: none;
  border-radius: var(--radius-control);
  color: var(--text-secondary);
  font-size: 14px;
  line-height: 1;
  cursor: pointer;
  padding: 6px 8px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}
.theme-toggle:hover {
  color: var(--text-primary);
  background: var(--bg-hover);
}
.theme-toggle-icon {
  font-size: 14px;
  width: 16px;
  text-align: center;
}
</style>
