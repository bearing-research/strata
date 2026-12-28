import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

import { highlightingFor } from '@codemirror/language'
import { EditorState } from '@codemirror/state'
import { EditorView } from '@codemirror/view'
import { tags } from '@lezer/highlight'

import { editorTheme } from './editorThemes.ts'

const CSS = readFileSync(new URL('../style.css', import.meta.url), 'utf8')
const LIGHT_AT = CSS.indexOf("[data-theme='light'] {\n  /* Catppuccin Latte")

/** A token's color in *mode*, through its aliases. */
function color(token: string, mode: 'light' | 'dark'): string {
  const blocks = mode === 'light' ? [CSS.slice(LIGHT_AT), CSS] : [CSS.slice(0, LIGHT_AT)]
  for (const block of blocks) {
    const value = block.match(new RegExp(`${token}: ([^;]+);`))?.[1]
    if (value) return value.startsWith('var(') ? color(value.slice(4, -1), mode) : value
  }
  throw new Error(`${token} is not set`)
}

function luminance(hex: string): number {
  const [r, g, b] = [1, 3, 5].map((at) => {
    const channel = parseInt(hex.slice(at, at + 2), 16) / 255
    return channel <= 0.03928 ? channel / 12.92 : ((channel + 0.055) / 1.055) ** 2.4
  })
  return 0.2126 * r + 0.7152 * g + 0.0722 * b
}

function contrast(a: string, b: string): number {
  const [low, high] = [luminance(a), luminance(b)].sort((x, y) => x - y)
  return (high + 0.05) / (low + 0.05)
}

for (const mode of ['light', 'dark'] as const) {
  test(`a ${mode} editor says so, and has one highlighter`, () => {
    const state = EditorState.create({ extensions: editorTheme(mode) })
    assert.equal(state.facet(EditorView.darkTheme), mode === 'dark')
    assert.equal(highlightingFor(state, [tags.keyword])?.split(' ').length, 1)
  })

  test(`text and code read on every ${mode} background`, () => {
    const inks = ['--text-primary', '--text-secondary', '--text-muted', '--syntax-keyword']
    inks.push('--syntax-string', '--syntax-number', '--syntax-definition', '--accent-kept')
    for (const ink of inks) {
      for (const ground of ['--bg-base', '--bg-elevated', '--bg-float']) {
        const ratio = contrast(color(ink, mode), color(ground, mode))
        assert.ok(ratio >= 4.4, `${ink} on ${ground}: ${ratio.toFixed(2)}`)
      }
    }
  })
}
