import { checkGenericPoint, modbus, type Driver, type Field } from './drivers.ts'
import type { SamplePoint } from './model.ts'
import Papa from 'papaparse'
import { checkMapping, checkPoint, createId, isBits, type Area, type Codec, type Collector, type Point } from './model.ts'

export type Format = 'csv' | 'json'
const headers = {
  id: '点位ID', name: '点位名称', function: '功能区', address: '零基地址', quantity: '数量',
  type: '数据类型', endian: '字序', endianIn: '字内字节序', unsigned: '无符号',
  readIndex: '字节偏移', scaleFactor: '缩放因子', scale: '保留小数位数',
  min: '量程下限', max: '量程上限', unit: '单位', propertyId: '属性ID', interval: '采集频率(ms)',
}
const keys = Object.keys(headers) as (keyof Point)[]
const fields = Object.values(headers)

export function encode(points: SamplePoint[], format: Format, driver?: Driver): string {
  const generic = driver && !modbus(driver)
  const columns = generic ? genericColumns(driver) : keys
  if (format === 'json') return JSON.stringify(points, null, 2)
  const data = points.map(point => columns.map(key => {
    const value = (point as unknown as Record<string, unknown>)[key]
    // Escape spreadsheet formulas without turning negative numeric limits into text.
    return typeof value === 'string' && /^[=+@\-\t\r]/.test(value) ? "'" + value : value
  }))
  return '\ufeff' + Papa.unparse({ fields: generic ? columns : fields, data })
}

export function download(points: SamplePoint[], format: Format, name: string, driver: Driver) {
  const file = new Blob([encode(points, format, driver)], { type: format === 'json' ? 'application/json' : 'text/csv' })
  const link = document.createElement('a')
  link.href = URL.createObjectURL(file)
  link.download = name + '.' + format
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}

type Row = Partial<Record<keyof Point, unknown>>
// Pro ModbusPointSheet CSV has no per-point endianness or property mapping.
// Reject write configurations instead of migrating them as active control points.
const proColumns = [
  '点位名称', '通道类型', '访问方式', '点位标识', '说明', '功能区', '数量', '数据类型', '整数格式',
  '缩放因子', '保留小数位数', '采集频率(ms)', '是否写入数据区长度', '数据区长度(byte)',
]

function proRow(row: Record<string, string>, index: number): Row {
  const prefix = '第 ' + (index + 1) + ' 条数据：'
  if (row['通道类型'] !== 'MODBUS_TCP' || row['访问方式'] !== 'read' ||
      row['是否写入数据区长度'] || row['数据区长度(byte)'])
    throw new Error(prefix + '仅可导入访问方式为 read 且无写入配置的 MODBUS_TCP 点位')
  if (row['整数格式'] && !['signed', 'unsigned'].includes(row['整数格式']))
    throw new Error(prefix + '整数格式应为 signed 或 unsigned')
  const bit = isBits(row['功能区'] as Area)
  if (!bit && !row['数据类型']) throw new Error(prefix + '缺少寄存器数据类型')
  return {
    name: row['点位名称'], function: row['功能区'], address: row['点位标识'],
    quantity: row['数量'], type: bit ? 'bits' : row['数据类型'],
    unsigned: !bit && row['整数格式'] === 'unsigned', scaleFactor: row['缩放因子'],
    scale: row['保留小数位数'] === '-1' ? undefined : row['保留小数位数'],
    interval: row['采集频率(ms)'] || 3000,
  }
}

function parseCsv(text: string) {
  const { data, errors } = Papa.parse<string[]>(text, { delimiter: ',', skipEmptyLines: 'greedy' })
  if (errors.length) throw new Error('CSV 格式错误，请检查双引号与分隔符')
  const [head, ...values] = data
  const columns = head?.map(key => key.trim())
  const pro = columns?.includes('点位标识')
  if (!columns || columns.some(key => !(pro ? proColumns : fields).includes(key)) ||
      new Set(columns).size !== columns.length)
    throw new Error('列名未知或重复，请使用模板中的列名')
  const rows = values.map((cells, index) => {
    if (cells.length !== columns.length) throw new Error('第 ' + (index + 1) + ' 条数据列数不符')
    const row = Object.fromEntries(columns.map((key, i) => [
      pro ? key : keys[fields.indexOf(key)], cells[i].trim().replace(/^'(?=[=+@\-])/, ''),
    ]))
    return pro ? proRow(row, index) : row
  })
  return { rows, pro }
}

function toPoint(row: Row): Point {
  if (!row || typeof row !== 'object' || Array.isArray(row)) throw new Error('应为点位对象')
  for (const key of Object.keys(row)) if (!Object.hasOwn(headers, key)) throw new Error('未知字段 ' + key)
  function text(key: keyof Point) {
    const v = row[key]
    if (v == null) return ''
    if (typeof v !== 'string') throw new Error(headers[key] + ' 应为文本')
    return v.trim()
  }
  function number(key: keyof Point) {
    const v = row[key]
    if (v == null || v === '') return undefined
    if (typeof v === 'number' && Number.isFinite(v)) return v
    if (key === 'address' && !/^\d+$/.test(String(v))) throw new Error('地址应为十进制非负整数')
    if (typeof v === 'string' && /^[-+]?(?:\d+\.?\d*|\.\d+)(?:[Ee][-+]?\d+)?$/.test(v)
        && Number.isFinite(Number(v))) return Number(v)
    throw new Error(headers[key] + ' 应为十进制数值')
  }
  const area = text('function') as Area
  const address = number('address')
  if (address == null) throw new Error('请填写零基地址')
  const unsigned = row.unsigned === '' || row.unsigned == null ? false : row.unsigned
  if (![true, false, 'true', 'false'].includes(unsigned as boolean | string))
    throw new Error('无符号应为 true 或 false')
  const p: Point = {
    id: text('id') || createId(), name: text('name'), function: area, address,
    type: (text('type') || (isBits(area) ? 'bits' : 'int16')) as Codec,
    quantity: number('quantity') ?? 1,
    endian: (text('endian') || 'BIG') as Point['endian'],
    endianIn: (text('endianIn') || 'BIG') as Point['endianIn'],
    unsigned: String(unsigned) === 'true', readIndex: number('readIndex'),
    scaleFactor: number('scaleFactor') ?? 1, scale: number('scale'),
    min: number('min'), max: number('max'), unit: text('unit') || undefined,
    propertyId: text('propertyId') || undefined, interval: number('interval'),
  }
  const error = checkPoint(p)
  if (error) throw new Error(error)
  return p
}

// A sheet updates complete rows by ID, or by area + offset when ID is absent.
// Work on a copy so any error leaves the saved points and draft unchanged.
export function preview(text: string, format: Format, target: Collector, driver?: Driver) {
  if (driver && !modbus(driver)) return genericPreview(text, format, target, driver)
  const collector = target as Collector<Point>
  const { rows, pro }: { rows: Row[]; pro: boolean } = format === 'json'
    ? { rows: JSON.parse(text.replace(/^\ufeff/, '')), pro: false }
    : parseCsv(text)
  if (!Array.isArray(rows) || !rows.length) throw new Error('请提供非空点位数组或 CSV 数据')
  const key = (p: Point) => p.function + '/' + p.address
  const existing = new Map(collector.points.map(p => [key(p), p]))
  const merged = new Map(collector.points.map(p => [p.id, p]))
  const changed = new Set<string>()
  const imported = rows.map((row, i) => {
    try {
      const p = toPoint(row)
      if (!row.id) p.id = existing.get(key(p))?.id ?? p.id
      if (changed.has(p.id)) throw new Error('重复点位 ID 或地址')
      changed.add(p.id)
      merged.set(p.id, p)
      return p
    } catch (e) {
      throw new Error('第 ' + (i + 1) + ' 条数据：' + (e instanceof Error ? e.message : String(e)))
    }
  })
  const points = [...merged.values()]
  const addresses = new Set<string>()
  for (const p of points) {
    if (addresses.has(key(p))) throw new Error('重复功能区和地址 ' + key(p))
    addresses.add(key(p))
  }
  const error = checkMapping(points, collector.deviceId)
  if (error) throw new Error(error)
  return { imported, points, pro, added: points.length - collector.points.length }
}

function genericColumns(driver: Driver) {
  return ['id', 'name', ...driver.point.map(f => f.key), 'unit', 'propertyId', 'interval']
}

function parseValue(raw: string, type?: Field['type']) {
  if (!raw) return undefined
  if (type === 'BOOLEAN' && (raw === 'true' || raw === 'false')) return raw === 'true'
  if ((type === 'INTEGER' || type === 'DECIMAL') && /^[-+]?(?:\d+\.?\d*|\.\d+)(?:[Ee][-+]?\d+)?$/.test(raw))
    return Number(raw)
  return raw.replace(/^'(?=[=+@\-])/, '')
}

function genericPreview(text: string, format: Format, collector: Collector, driver: Driver) {
  const columns = genericColumns(driver)
  const types = new Map(driver.point.map(f => [f.key, f.type]))
  types.set('interval', 'INTEGER')
  let rows: unknown
  if (format === 'json') {
    rows = JSON.parse(text.replace(/^\ufeff/, ''))
  } else {
    const { data, errors } = Papa.parse<string[]>(text, { delimiter: ',', skipEmptyLines: 'greedy' })
    const [head, ...values] = data
    if (errors.length || !head || head.some(k => !columns.includes(k)) || new Set(head).size !== head.length)
      throw new Error('请使用当前驱动的 CSV 模板')
    rows = values.map(cells => {
      if (cells.length !== head.length) throw new Error('数据列数不符')
      return Object.fromEntries(head.map((key, i) => [key, parseValue(cells[i].trim(), types.get(key))]))
    })
  }
  if (!Array.isArray(rows) || !rows.length) throw new Error('请提供非空点位数组或 CSV 数据')
  const merged = new Map(collector.points.map(p => [p.id, p]))
  const changed = new Set<string>()
  const imported = rows.map((row, i) => {
    const prefix = '第 ' + (i + 1) + ' 条数据：'
    if (!row || typeof row !== 'object' || Array.isArray(row) || Object.keys(row).some(k => !columns.includes(k)))
      throw new Error(prefix + '包含当前驱动无法识别的字段')
    const p: SamplePoint = { ...row, id: row.id || createId() }
    const error = checkGenericPoint(driver, p)
    if (error) throw new Error(prefix + error)
    if (changed.has(p.id)) throw new Error(prefix + '重复点位 ID')
    changed.add(p.id)
    merged.set(p.id, p)
    return p
  })
  const points = [...merged.values()]
  const error = checkMapping(points, collector.deviceId)
  if (error) throw new Error(error)
  return { imported, points, pro: false, added: points.length - collector.points.length }
}
