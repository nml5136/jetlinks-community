import { test } from 'node:test'
import assert from 'node:assert/strict'
import { area, initial, position, readingText, rectangle } from '../src/analytics.ts'

test('coordinates are normalized against the video surface in either drawing direction', () => {
  const surface = { left: 50, top: 100, width: 800, height: 600 }
  assert.deepEqual(position(250, 400, surface), [.25, .5])
  assert.deepEqual(position(49, 701, surface), [0, 1])
  assert.deepEqual(rectangle([[.75, .75], [.25, .5]]), { x: .25, y: .5, width: .5, height: .25 })
})

test('algorithm changes and independent configurations have no shared vertices', () => {
  const c = initial('v01-zone-intrusion')
  c.points = area()
  assert.deepEqual(initial('read-analog').points, [])
  assert.equal(initial('v06-duty-absence').duration, 5000)
  assert.equal(c.points.length, 4)
})

test('zero is a valid measurement, uncertain or absent values must never look valid', () => {
  assert.equal(readingText({ quality: 'GOOD', value: 0, unit: 'V' }), '0 V')
  assert.match(readingText({ quality: 'INVALID', value: 10, unit: 'V' }), /无有效读数/)
  assert.match(readingText({ quality: 'GOOD', unit: 'V' }), /无有效读数/)
  assert.match(readingText({ quality: 'UNCERTAIN', reasonCode: 'DECIMAL_AMBIGUOUS' }), /小数位/)
})
