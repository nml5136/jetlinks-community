import { test } from 'node:test'
import assert from 'node:assert/strict'
import { activeFields, checkGenericPoint, checkFields, createPoint, defaults, describe, location } from '../src/drivers.ts'
import { encode, preview } from '../src/sheet.ts'

const driver = {
  id: 'TAGS', name: '标签',
  channel: [{ key: 'source', label: '数据源', type: 'TEXT', required: true }],
  collector: [{ key: 'slot', label: '槽位', type: 'INTEGER', initial: 0, min: 0, max: 3 }],
  point: [
    { key: 'symbol', label: '标识', type: 'TEXT', required: true },
    { key: 'codec', label: '编码', type: 'SELECT', initial: 'ASCII', options: ['ASCII', 'UTF8'] },
    { key: 'trim', label: '去空格', type: 'BOOLEAN', initial: false },
    { key: 'factor', label: '倍率', type: 'DECIMAL', initial: 0.1 },
  ],
}
const collector = { points: [], deviceId: 'meter' }
const tag = { ...createPoint(driver), name: '状态', symbol: 'run.tag', interval: 0 }

test('driver fields preserve zero and false, enforce ranges and avoid TCP defaults', () => {
  assert.deepEqual(defaults(driver.collector), { slot: 0 })
  assert.equal(tag.trim, false)
  assert.equal(tag.address, undefined)
  assert.ok(checkFields(driver.channel, { source: ' ' }))
  assert.ok(checkFields(driver.collector, { slot: 1.5 }))
  assert.ok(checkFields(driver.collector, { slot: 4 }))
  assert.ok(checkFields(driver.point, { ...tag, codec: 'x' }))
  assert.equal(checkFields(driver.point, tag), undefined)
  assert.equal(describe(driver.collector, { slot: 0 }), '槽位 0')
  assert.match(location(driver, tag)[0], /标识 run\.tag/)
})

test('generic point sheet round-trips typed fields and merges IDs without addresses', () => {
  for (const format of ['csv', 'json']) {
    const text = encode([tag], format, driver)
    assert.doesNotMatch(text, /寄存器|零基地址/)
    const result = preview(text, format, { points: [{ ...tag, name: '旧名称' }] }, driver)
    assert.equal(result.added, 0)
    assert.deepEqual(JSON.parse(JSON.stringify(result.points)), [tag])
  }
})

test('generic sheet rejects foreign fields, invalid periods and duplicates', () => {
  const parse = rows => preview(JSON.stringify(rows), 'json', collector, driver)
  assert.throws(() => parse([tag, tag]), /重复/)
  assert.throws(() => parse([{ ...tag, address: 3 }]), /无法识别/)
  assert.throws(() => parse([{ ...tag, interval: 1 }]), /周期/)
  assert.throws(() => parse([{ ...tag, trim: 'false' }]), /去空格/)
  assert.throws(() => parse([{ ...tag, symbol: '' }]), /标识/)
})

const s7 = { id: 'S7', point: [
  { key: 'area', label: '存储区', type: 'SELECT', options: ['DB', 'M'], initial: 'DB' },
  { key: 'dbNumber', label: 'DB', type: 'INTEGER', required: true, initial: 1, visibleWhen: { area: ['DB'] } },
  { key: 'type', label: '类型', type: 'SELECT', options: ['BOOL', 'INT'], initial: 'INT' },
  { key: 'offset', label: '偏移', type: 'INTEGER', initial: 0 },
  { key: 'bitOffset', label: '位偏移', type: 'INTEGER', required: true, min: 0, max: 7, initial: 0,
    visibleWhen: { type: ['BOOL'] } },
  { key: 'scaleFactor', label: '倍率', type: 'DECIMAL', initial: 1, visibleWhen: { type: ['INT'] } },
] }

test('S7 switches DB and bit fields without leaking stale options to saved records or templates', () => {
  const p = { ...createPoint(s7), name: '状态' }
  assert.equal(p.bitOffset, undefined)
  assert.equal(location(s7, p)[0], 'DB1.DBW0')
  const bit = { ...p, type: 'BOOL', bitOffset: 3 }
  assert.equal(location(s7, bit)[0], 'DB1.DBX0.3')
  const m = activeFields(s7.point, { ...bit, area: 'M' })
  assert.equal(location(s7, m)[0], 'M0.3')
  assert.equal(m.dbNumber, undefined)
  assert.equal(m.scaleFactor, undefined)
  assert.equal(checkGenericPoint(s7, m), undefined)
  assert.ok(checkGenericPoint(s7, { ...m, bitOffset: 8 }))
  assert.throws(() => preview(JSON.stringify([bit]), 'json', collector, s7), /倍率/)
  assert.equal(preview(encode([m], 'csv', s7), 'csv', collector, s7).points[0].bitOffset, 3)
})

test('OPC UA profile applies to encrypted endpoints only and NodeId survives spreadsheet import', () => {
  const fields = [{ key: 'profile', type: 'TEXT', required: true, label: '别名',
    visibleWhen: { securityPolicy: ['Basic256Sha256'] } }]
  assert.ok(checkFields(fields, { securityPolicy: 'Basic256Sha256' }))
  assert.deepEqual(activeFields(fields, { profile: 'SITE', securityPolicy: 'None' }), { securityPolicy: 'None' })
  const ua = { id: 'OPC_UA', point: [{ key: 'nodeId', type: 'TEXT', label: 'NodeId', required: true }] }
  const p = { ...createPoint(ua), name: '流量', nodeId: 'ns=2;s=Main.Flow,1' }
  assert.equal(preview(encode([p], 'csv', ua), 'csv', collector, ua).points[0].nodeId, p.nodeId)
  assert.ok(checkGenericPoint(ua, { ...p, nodeId: '2:Main.Flow' }))
})
