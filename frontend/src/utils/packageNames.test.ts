import assert from 'node:assert/strict'
import test from 'node:test'

import { packageNames } from './packageNames.ts'

test('several names are several packages', () => {
  assert.deepEqual(packageNames(' pandas matplotlib '), ['pandas', 'matplotlib'])
  assert.deepEqual(packageNames('pandas, scipy>=1.11,<2 torch'), [
    'pandas',
    'scipy>=1.11,<2',
    'torch',
  ])
})

test('one requirement stays whole', () => {
  for (const one of [
    'numpy>=1,<3',
    'numpy >= 1, < 3',
    'uvicorn[http2, standard]',
    'numpy; python_version < "3.13"',
    'six @ https://example.com/six-1.0-py2.py3-none-any.whl',
  ]) {
    assert.deepEqual(packageNames(one), [one])
  }
})

test('a pasted install command names its packages', () => {
  assert.deepEqual(packageNames('%pip install pandas scipy'), ['pandas', 'scipy'])
  assert.deepEqual(packageNames('uv add polars'), ['polars'])
  assert.deepEqual(packageNames('PIP  install -U "scipy>=1.11" pandas -q'), [
    'scipy>=1.11',
    'pandas',
  ])
  assert.deepEqual(packageNames('conda install numpy'), ['numpy'])
})

test("another command's words are not packages", () => {
  for (const command of [
    'pip uninstall pandas',
    'uv remove pandas',
    'pdm add pandas',
    'pip install',
  ]) {
    assert.throws(() => packageNames(command), /Type only the packages/)
  }
  assert.deepEqual(packageNames('uv'), ['uv'], 'a tool can be a package')
})
