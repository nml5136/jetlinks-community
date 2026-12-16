import { areas, createId, newPoint, validId, validInterval, type SamplePoint, type Point } from './model.ts'

export interface Field {
  key: string
  label: string
  type: 'TEXT' | 'INTEGER' | 'DECIMAL' | 'BOOLEAN' | 'SELECT'
  required: boolean
  initial?: string | number | boolean | null
  min?: number
  max?: number
  options: string[]
  hint?: string
  visibleWhen?: Record<string, string[]>
}

export interface Driver {
  id: string
  name: string
  channel: Field[]
  collector: Field[]
  point: Field[]
}

export const modbus = (driver: Driver) => driver.id === 'MODBUS_TCP'

export function visible(field: Field, data: object) {
  const values = data as Record<string, unknown>
  return Object.entries(field.visibleWhen ?? {}).every(([key, options]) => options.includes(String(values[key])))
}

// Keep hidden edits local to the draft. Neither a protocol switch nor a type change
// should send a stale DB number, bit address or credential reference to the server.
export function activeFields<T extends object>(fields: Field[], data: T): T {
  const result = { ...data }
  for (const field of fields) {
    if (!visible(field, data)) delete (result as Record<string, unknown>)[field.key]
  }
  return result
}

export function defaults(fields: Field[]) {
  return Object.fromEntries(fields.filter(f => f.initial != null).map(f => [f.key, f.initial]))
}

export function createPoint(driver: Driver): SamplePoint {
  return modbus(driver) ? newPoint() : activeFields(driver.point, { ...defaults(driver.point), id: createId(), name: '' })
}

export function checkFields(fields: Field[], data: object) {
  for (const field of fields) {
    const value = (data as Record<string, unknown>)[field.key]
    if (!visible(field, data)) {
      if (value != null && value !== '') return '当前配置不适用' + field.label
      continue
    }
    if (value == null || (typeof value === 'string' && !value.trim())) {
      if (field.required) return '请填写' + field.label
      continue
    }
    if (field.type === 'BOOLEAN' && typeof value !== 'boolean'
        || field.type === 'TEXT' && typeof value !== 'string'
        || field.type === 'SELECT' && (typeof value !== 'string' || !field.options.includes(value)))
      return field.label + '的值无效'
    if (field.type === 'DECIMAL' || field.type === 'INTEGER') {
      if (typeof value !== 'number' || !Number.isFinite(value)
          || field.type === 'INTEGER' && !Number.isSafeInteger(value)
          || field.min != null && value < field.min || field.max != null && value > field.max)
        return '请检查' + field.label + '的数值与范围'
    }
  }
}

export function checkGenericPoint(driver: Driver, point: SamplePoint) {
  if (typeof point.id !== 'string' || !validId(point.id) || typeof point.name !== 'string' || !point.name.trim()) return '请检查点位名称和 ID'
  if ([point.propertyId, point.unit].some(value => value != null && typeof value !== 'string'))
    return '单位与属性 ID 应为文本'
  if (point.interval != null && !validInterval(point.interval)) return '周期应为 0 或 100 到 86400000 毫秒'
  const error = checkFields(driver.point, point)
  if (error) return error
  const data = point as SamplePoint & Record<string, unknown>
  if (driver.id === 'S7' && data.type === 'STRING' && data.area !== 'DB') return 'STRING 仅支持 DB 区'
  if (driver.id === 'OPC_UA' && !/^(?:ns=\d+;)?(?:i=\d+|[sgb]=.+)$/.test(String(data.nodeId)))
    return '请检查 NodeId 格式，例如 ns=2;s=Temperature'
  if (['S7', 'OPC_UA'].includes(driver.id) && data.scaleFactor === 0) return '缩放因子不能为 0'
}

export function describe(fields: Field[], data: object) {
  const values = data as Record<string, unknown>
  return fields.filter(f => visible(f, data) && values[f.key] != null && values[f.key] !== '').map(f => {
    const value = values[f.key]
    return f.label + ' ' + (typeof value === 'boolean' ? (value ? '是' : '否') : String(value))
  }).join(' · ')
}

export function location(driver: Driver, point: SamplePoint) {
  const data = point as SamplePoint & Record<string, unknown>
  if (driver.id === 'OPC_UA') return [String(data.nodeId ?? ''), String(data.type ?? '')]
  if (driver.id === 'S7') {
    const prefix = data.area === 'DB' ? 'DB' + data.dbNumber + '.DB' : String(data.area)
    if (data.type === 'LREAL') return [prefix.replace(/\.DB$/, '') + ' · 字节偏移 ' + data.offset, 'LREAL']
    const size: Record<string, string> = { BOOL: 'X', INT: 'W', UINT: 'W', REAL: 'D', DINT: 'D', UDINT: 'D' }
    const width = data.type === 'BOOL' && data.area !== 'DB' ? '' : size[String(data.type)] ?? 'B'
    const bit = data.type === 'BOOL' ? '.' + data.bitOffset : ''
    return [prefix + width + data.offset + bit, String(data.type) + (data.type === 'STRING' ? '(' + data.length + ')' : '')]
  }
  if (!modbus(driver)) return [describe(driver.point, point) || point.id, '']
  const p = point as Point
  return [areas[p.function].label + ' / ' + p.address, p.type + ' · 数量 ' + p.quantity]
}
