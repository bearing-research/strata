import assert from 'node:assert/strict'
import test from 'node:test'

import { aiDraftProblem, draftToRequest, parseAiSettings, settingsToDraft } from './aiDraft.ts'

const LOCAL = {
  base_url: 'http://localhost:11434/v1',
  model: 'llama3',
  timeout_seconds: 120,
  api_key_set: false,
}

test('settings from the server round-trip through the form', () => {
  const draft = settingsToDraft(parseAiSettings(LOCAL))
  assert.deepEqual(draft, {
    baseUrl: 'http://localhost:11434/v1',
    model: 'llama3',
    timeoutSeconds: '120',
  })
  assert.deepEqual(draftToRequest(draft), {
    base_url: 'http://localhost:11434/v1',
    model: 'llama3',
    timeout_seconds: 120,
  })
})

test('an empty field is sent as null, which removes that key', () => {
  assert.deepEqual(draftToRequest({ baseUrl: '  ', model: '', timeoutSeconds: '' }), {
    base_url: null,
    model: null,
    timeout_seconds: null,
  })
})

test('a missing or malformed payload reads as nothing set', () => {
  assert.deepEqual(parseAiSettings(undefined), {
    baseUrl: null,
    model: null,
    timeoutSeconds: null,
    apiKeySet: false,
  })
  assert.equal(parseAiSettings({ ...LOCAL, api_key_set: true }).apiKeySet, true)
})

test('the form refuses what the server would', () => {
  const ok = { baseUrl: '', model: '', timeoutSeconds: '' }
  assert.equal(aiDraftProblem(ok), null)
  assert.equal(aiDraftProblem({ ...ok, baseUrl: 'https://llm.example/v1' }), null)
  assert.match(aiDraftProblem({ ...ok, baseUrl: 'localhost:11434' }) ?? '', /http\(s\) URL/)
  assert.match(aiDraftProblem({ ...ok, baseUrl: 'ftp://llm.example' }) ?? '', /http\(s\) URL/)
  assert.match(aiDraftProblem({ ...ok, baseUrl: 'not a url' }) ?? '', /http\(s\) URL/)
  assert.match(aiDraftProblem({ ...ok, baseUrl: 'http:localhost:11434/v1' }) ?? '', /http\(s\) URL/)
  assert.match(
    aiDraftProblem({ ...ok, baseUrl: 'http://localhost:99999/v1' }) ?? '',
    /http\(s\) URL/,
  )
  assert.match(aiDraftProblem({ ...ok, baseUrl: 'http://a b/v1' }) ?? '', /http\(s\) URL/)
  assert.match(aiDraftProblem({ ...ok, timeoutSeconds: '0' }) ?? '', /positive/)
  assert.match(aiDraftProblem({ ...ok, timeoutSeconds: 'soon' }) ?? '', /positive/)
  assert.equal(aiDraftProblem({ ...ok, timeoutSeconds: '90.5' }), null)
})
