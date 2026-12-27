import assert from 'node:assert/strict'
import test from 'node:test'

import { nameOf, peopleFromMessage } from './people.ts'

test('a person is called by the name the framing page gave', () => {
  const names = peopleFromMessage({ type: 'strata:host:people', people: { user_1: 'Ana Ruiz' } })
  assert.deepEqual(names, { user_1: 'Ana Ruiz' })
  assert.equal(nameOf(names!, 'user_1'), 'Ana Ruiz')
})

test('someone without a name keeps their identity', () => {
  assert.equal(nameOf({ user_1: 'Ana Ruiz' }, 'user_2'), 'user_2')
  assert.equal(nameOf({}, 'constructor'), 'constructor')
})

test('only a people message counts, and only its named entries', () => {
  assert.equal(peopleFromMessage(null), null)
  assert.equal(peopleFromMessage({ type: 'strata:frame:focus', cellId: 'c1' }), null)
  assert.equal(peopleFromMessage({ type: 'strata:host:people' }), null)
  assert.deepEqual(
    peopleFromMessage({ type: 'strata:host:people', people: { a: 1, b: ' ', c: 'Bo' } }),
    { c: 'Bo' },
  )
})
