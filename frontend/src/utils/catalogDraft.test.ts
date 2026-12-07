import assert from 'node:assert/strict'
import test from 'node:test'

import {
  catalogProblem,
  catalogsToDrafts,
  draftsToCatalogs,
  isSecretProperty,
  parseCatalogs,
} from './catalogDraft.ts'

const GLUE = { type: 'glue', 'glue.id': '123456789012', strata_credential: 'lake-ro' }

test('the blocks round-trip through the form', () => {
  assert.deepEqual(draftsToCatalogs(catalogsToDrafts({ lake: GLUE })), { lake: GLUE })
})

test('a row with no property name is left out, and names and values are trimmed', () => {
  const drafts = [
    {
      name: ' lake ',
      properties: [
        { key: ' type ', value: ' rest ' },
        { key: '', value: '' },
      ],
    },
  ]
  assert.deepEqual(draftsToCatalogs(drafts), { lake: { type: 'rest' } })
})

test('a secret is a property the server refuses; the named credential is not', () => {
  for (const key of [
    's3.secret-access-key',
    's3.session-token',
    'adls.account-key',
    'adls.connection-string',
    'header.Authorization',
    'credential',
  ]) {
    assert.equal(isSecretProperty(key), true, key)
  }
  for (const key of ['strata_credential', 's3.access-key-id', 'uri', 'glue.region']) {
    assert.equal(isSecretProperty(key), false, key)
  }
  assert.equal(isSecretProperty('uri', 'postgresql://admin:hunter2@db/iceberg'), true)
  assert.equal(isSecretProperty('uri', 'postgresql://reader@db/iceberg'), false)
})

test('a draft the server would refuse says why', () => {
  const ok = { name: 'lake', properties: [{ key: 'type', value: 'rest' }] }
  assert.equal(catalogProblem(ok, [ok]), null)
  assert.match(catalogProblem({ ...ok, name: '' }, []) ?? '', /required/)
  assert.match(catalogProblem({ ...ok, name: 'my-lake' }, []) ?? '', /letters, digits/)
  const twin = { ...ok }
  assert.match(catalogProblem(ok, [ok, twin]) ?? '', /Duplicate name/)
  const secret = { name: 'lake', properties: [{ key: 's3.secret-access-key', value: 'x' }] }
  assert.match(catalogProblem(secret, []) ?? '', /strata_credential/)
  const nameless = { name: 'lake', properties: [{ key: '', value: 'rest' }] }
  assert.match(catalogProblem(nameless, []) ?? '', /needs a name/)
})

test('anything under catalogs that is not a block is dropped', () => {
  const raw = { lake: { type: 'rest' }, stray: 'x', list: [1] }
  assert.deepEqual(parseCatalogs(raw), { lake: { type: 'rest' } })
  assert.deepEqual(parseCatalogs(undefined), {})
})

test('a value not edited goes back as the file had it', () => {
  const catalogs = { lake: { type: 'rest', 'rest.sigv4-enabled': true, glue: { id: '1' } } }
  const drafts = catalogsToDrafts(catalogs)
  assert.deepEqual(draftsToCatalogs(drafts), catalogs)
  drafts[0].properties[1].value = 'false'
  assert.equal(draftsToCatalogs(drafts).lake['rest.sigv4-enabled'], 'false')
})

test('two names that differ only in case are one catalog to DuckDB', () => {
  const lake = { name: 'lake', properties: [] }
  assert.match(catalogProblem(lake, [lake, { name: 'Lake', properties: [] }]) ?? '', /Duplicate/)
})
