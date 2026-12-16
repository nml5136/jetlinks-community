import { test } from 'node:test'
import assert from 'node:assert/strict'
import { checkPoint, checkMapping, matchProperties, newPoint } from '../src/model.ts'
import { encode, preview } from '../src/sheet.ts'

const first = { ...newPoint(), name: '压力', address: 0, scaleFactor: 0.1, scale: 0, min: -10, unit: 'Pa' }
const collector = { points: [first], deviceId: 'pump' }
const parse = (...rows) => preview(JSON.stringify(rows), 'json', collector)

test('zero is valid, numeric widths and area limits agree with the TCP reader', () => {
  assert.equal(checkPoint({ ...first, address: 65535, interval: 0 }), undefined)
  assert.ok(checkPoint({ ...first, address: 65535, quantity: 2 }))
  assert.ok(checkPoint({ ...first, type: 'int32', quantity: 2, readIndex: 1 }))
  assert.ok(checkPoint({ ...first, quantity: 126 }))
  assert.ok(checkPoint({ ...first, scaleFactor: 0 }))
  assert.ok(checkPoint({ ...first, interval: 50 }))
  assert.ok(checkPoint({ ...first, type: 'int64', quantity: 4, unsigned: true }))
  assert.equal(checkPoint({ ...newPoint(), name: '线圈', function: 'Coils', type: 'bits', quantity: 2000 }), undefined)
})

test('CSV and JSON preserve IDs, decimal values, manual periods, commas and quotes', () => {
  const points = [{ ...first, name: '压力,表"一"', interval: 0 }, { ...newPoint(), name: '=1+2', address: 1 }]
  for (const format of ['csv', 'json']) {
    const source = encode(points, format)
    if (format === 'csv') assert.match(source, /'=1\+2/)
    const result = preview(source, format, collector)
    assert.equal(result.added, 1)
    assert.deepEqual(JSON.parse(JSON.stringify(result.points)), points)
  }
})

test('sheet updates by area and offset when ID is blank and preserves other areas', () => {
  const result = parse({ ...first, id: '', name: '新值' }, { ...first, id: '', function: 'InputRegisters' })
  assert.equal(result.added, 1)
  assert.equal(result.points[0].id, first.id)
  assert.equal(result.points[0].name, '新值')
  assert.notEqual(result.points[1].id, first.id)
  assert.equal(first.name, '压力')
})

test('rejects partially invalid imports, ambiguous offsets, and duplicate mappings before save', () => {
  assert.throws(() => parse({ ...first, address: null }), /零基地址/)
  assert.throws(() => parse({ ...first, address: '0x01' }), /十进制/)
  assert.throws(() => parse(first, { ...first, address: '40001-1' }), /第 2 条数据/)
  assert.throws(() => parse(first, { ...first, id: 'other' }), /重复/)
  assert.throws(() => parse(first, first), /重复/)
  assert.throws(() => parse({ ...first, propertyId: 'x' }, { ...first, id: 'b', address: 1, propertyId: 'x' }), /重复映射/)
  assert.throws(() => parse({ ...first, accessModes: ['write'] }), /未知字段/)
  assert.throws(() => preview('点位名称,零基地址,零基地址\n温度,0,1', 'csv', collector), /列名/)
  assert.deepEqual(collector.points, [first])
})

test('mapping keeps manual choices and skips ambiguous names, units and occupied attributes', () => {
  const properties = [{ id: 'press', name: '压力', type: 'float', unit: 'Pa' }]
  const mapped = matchProperties([first], properties)
  assert.equal(mapped[0].propertyId, 'press')
  assert.equal(checkMapping(mapped), '请先在采集器中绑定设备')
  assert.ok(checkMapping(mapped, 'device', []))
  assert.equal(matchProperties([first, mapped[0]], properties)[0].propertyId, undefined)
  assert.equal(matchProperties([first, { ...first }], properties)[0].propertyId, undefined)
  assert.equal(matchProperties([{ ...first, unit: 'kPa' }], properties)[0].propertyId, undefined)
  assert.equal(first.propertyId, undefined)
})

test('imports the original read-only ModbusPointSheet CSV and rejects write settings', () => {
  const headers = '功能区,数量,数据类型,整数格式,缩放因子,保留小数位数,采集频率(ms),是否写入数据区长度,数据区长度(byte),点位名称,通道类型,访问方式,点位标识,说明\n'
  const value = 'HoldingRegisters,1,int16,unsigned,0.1,1,3000,,,温度,MODBUS_TCP,read,0,'
  const bit = 'Coils,1,int8,signed,1,-1,0,,,运行,MODBUS_TCP,read,0,'
  const result = preview(headers + value + '\n' + bit, 'csv', collector)
  assert.equal(result.pro, true)
  assert.equal(result.added, 1)
  assert.equal(result.imported[0].id, first.id)
  assert.equal(result.imported[0].unsigned, true)
  assert.equal(result.imported[0].scaleFactor, 0.1)
  assert.equal(result.imported[1].type, 'bits')
  assert.equal(result.imported[1].scale, undefined)
  assert.equal(result.imported[1].interval, 0)
  assert.throws(() => preview(headers + value.replace('read', '"read,write"'), 'csv', collector), /仅可导入/)
  assert.throws(() => preview(headers + value.replace(',,,', ',true,2,'), 'csv', collector), /写入配置/)
})
