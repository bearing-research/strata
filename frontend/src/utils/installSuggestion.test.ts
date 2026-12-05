import assert from 'node:assert/strict'
import { test } from 'node:test'
import { clearInstalledSuggestions } from './installSuggestion.ts'

type Cell = { suggestInstall?: string; suggestInstallLanguage?: 'python' | 'r' }

test('an install clears the offer of every cell that asked for that package', () => {
  const cells: Cell[] = [
    { suggestInstall: 'matplotlib', suggestInstallLanguage: 'python' },
    { suggestInstall: 'Matplotlib ', suggestInstallLanguage: 'python' },
    { suggestInstall: 'pandas', suggestInstallLanguage: 'python' },
  ]
  clearInstalledSuggestions(cells, 'add', 'matplotlib')
  assert.deepEqual(cells, [
    { suggestInstall: undefined, suggestInstallLanguage: undefined },
    { suggestInstall: undefined, suggestInstallLanguage: undefined },
    { suggestInstall: 'pandas', suggestInstallLanguage: 'python' },
  ])
})

test('a Python install leaves an R offer of the same name, and the other way round', () => {
  const cells: Cell[] = [{ suggestInstall: 'data.table', suggestInstallLanguage: 'r' }]
  clearInstalledSuggestions(cells, 'add', 'data.table')
  assert.equal(cells[0].suggestInstall, 'data.table')
  clearInstalledSuggestions(cells, 'r_add', 'data.table')
  assert.equal(cells[0].suggestInstall, undefined)
})

test('a remove, or an install with no package, clears nothing', () => {
  const cells: Cell[] = [{ suggestInstall: 'pandas', suggestInstallLanguage: 'python' }]
  clearInstalledSuggestions(cells, 'remove', 'pandas')
  clearInstalledSuggestions(cells, 'add', null)
  assert.equal(cells[0].suggestInstall, 'pandas')
})
