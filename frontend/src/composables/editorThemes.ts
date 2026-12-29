import type { Extension } from '@codemirror/state'
import { EditorView } from '@codemirror/view'
import { HighlightStyle, syntaxHighlighting } from '@codemirror/language'
import { tags } from '@lezer/highlight'

// Every color is a token from style.css, so the editor sits on its cell and follows the theme.
// CodeMirror still has to be told which kind of theme it is in, for its own defaults.

const syntax = HighlightStyle.define([
  { tag: [tags.keyword, tags.modifier, tags.operatorKeyword], color: 'var(--syntax-keyword)' },
  { tag: [tags.string, tags.special(tags.string), tags.regexp], color: 'var(--syntax-string)' },
  {
    tag: [tags.number, tags.bool, tags.null, tags.atom, tags.escape, tags.meta],
    color: 'var(--syntax-number)',
  },
  {
    tag: [
      tags.function(tags.definition(tags.variableName)),
      tags.definition(tags.className),
      tags.typeName,
      tags.className,
    ],
    color: 'var(--syntax-definition)',
  },
  { tag: [tags.comment, tags.quote], color: 'var(--text-muted)' },
  { tag: [tags.operator, tags.punctuation, tags.bracket], color: 'var(--text-secondary)' },
  { tag: tags.heading, fontWeight: '600' },
  { tag: tags.strong, fontWeight: '600' },
  { tag: tags.emphasis, fontStyle: 'italic' },
  { tag: tags.strikethrough, textDecoration: 'line-through' },
  { tag: [tags.link, tags.url], color: 'var(--accent-primary)' },
  { tag: tags.invalid, color: 'var(--accent-danger)' },
])

const colors = {
  '&': { color: 'var(--text-primary)', backgroundColor: 'transparent' },
  '&.cm-focused': { outline: 'none' },
  '.cm-content': { caretColor: 'var(--accent-primary)' },
  '.cm-cursor, .cm-dropCursor': { borderLeftColor: 'var(--accent-primary)' },
  '&.cm-focused > .cm-scroller > .cm-selectionLayer .cm-selectionBackground, .cm-selectionBackground, ::selection':
    { backgroundColor: 'var(--selection)' },
  // The cell's own color and not transparent: a long line scrolls under the line numbers.
  '.cm-gutters': {
    backgroundColor: 'var(--bg-elevated)',
    color: 'var(--text-muted)',
    border: 'none',
  },
  // Only where the cursor is: every cell has an active line, and one page has many cells.
  '.cm-activeLine, .cm-activeLineGutter': { backgroundColor: 'transparent' },
  '&.cm-focused .cm-activeLine, &.cm-focused .cm-activeLineGutter': {
    backgroundColor: 'var(--bg-hover)',
  },
  '&.cm-focused .cm-activeLineGutter': { color: 'var(--text-primary)' },
}

const themes = {
  light: [EditorView.theme(colors, { dark: false }), syntaxHighlighting(syntax)],
  dark: [EditorView.theme(colors, { dark: true }), syntaxHighlighting(syntax)],
}

/** The cell editor's theme and syntax colors for *mode*. */
export function editorTheme(mode: 'light' | 'dark'): Extension {
  return themes[mode]
}
