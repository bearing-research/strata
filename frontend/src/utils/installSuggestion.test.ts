import assert from 'node:assert/strict'
import { test } from 'node:test'
import { clearInstalledSuggestions } from './installSuggestion.ts'

type Cell = {
  suggestInstall?: string
  suggestInstallLanguage?: 'python' | 'r'
  installedPackage?: string
}

const asking = (name: string, language: 'python' | 'r' = 'python'): Cell => ({
  suggestInstall: name,
  suggestInstallLanguage: language,
})
const installed = (name: string): Cell => ({
  suggestInstall: undefined,
  suggestInstallLanguage: undefined,
  installedPackage: name,
})

test('an install turns every matching offer into the installed note', () => {
  const cells = [asking('matplotlib'), asking('Matplotlib'), asking('pandas')]
  clearInstalledSuggestions(cells, 'add', 'matplotlib')
  assert.deepEqual(cells, [installed('matplotlib'), installed('Matplotlib'), asking('pandas')])
})

test('a Python requirement matches by its name: no version or extras, PEP 503 folding', () => {
  const cells = [asking('scikit-learn'), asking('ruamel.yaml'), asking('requests')]
  clearInstalledSuggestions(cells, 'add', 'scikit_learn>=1.5')
  clearInstalledSuggestions(cells, 'add', 'Ruamel-YAML')
  clearInstalledSuggestions(cells, 'add', 'requests[socks]')
  assert.deepEqual(cells, [
    installed('scikit-learn'),
    installed('ruamel.yaml'),
    installed('requests'),
  ])
})

test('an install of several packages answers the offer of each', () => {
  const cells = [asking('pandas'), asking('scipy'), asking('torch')]
  clearInstalledSuggestions(cells, 'add', 'pandas scipy>=1.11')
  assert.deepEqual(cells, [installed('pandas'), installed('scipy'), asking('torch')])
})

test('an R install matches R offers only, case and all', () => {
  const cells = [asking('data.table', 'r'), asking('Data.Table', 'r'), asking('data.table')]
  clearInstalledSuggestions(cells, 'r_add', 'data.table')
  assert.deepEqual(cells, [
    installed('data.table'),
    asking('Data.Table', 'r'),
    asking('data.table'),
  ])
})

test('a remove, or an install with no package, changes nothing', () => {
  const cells = [asking('pandas')]
  clearInstalledSuggestions(cells, 'remove', 'pandas')
  clearInstalledSuggestions(cells, 'add', null)
  clearInstalledSuggestions(cells, 'add', '>=1')
  assert.deepEqual(cells, [asking('pandas')])
})
