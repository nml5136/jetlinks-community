// Match the function and codec identifiers used in DataCollect / SaveModBus.
export const areas = {
  Coils: { label: '01 线圈', base: 1 },
  DiscreteInputs: { label: '02 离散输入', base: 10001 },
  HoldingRegisters: { label: '03 保持寄存器', base: 40001 },
  InputRegisters: { label: '04 输入寄存器', base: 30001 },
}
export const widths = {
  int8: 1, int16: 2, int32: 4, int64: 8, ieee754_float: 4, ieee754_double: 8,
  hex: 0, bits: 0,
}
export const qualities = {
  GOOD: ['正常', 'success'],
  TIMEOUT: ['超时', 'error'],
  PROTOCOL_ERROR: ['从站异常响应', 'error'],
  OUT_OF_RANGE: ['越界', 'warning'],
  DECODE_ERROR: ['解析失败', 'error'],
  IO_ERROR: ['通信异常', 'error'],
  STALE: ['过期', 'warning'],
  REPORT_ERROR: ['上报失败', 'error'],
}
export type Area = keyof typeof areas
export type Codec = keyof typeof widths
type Order = 'BIG' | 'LITTLE'

export interface Channel {
  id: string
  name: string
  provider: string
  requestTimeout: number
  enabled: boolean
  version: number
  collectors: Collector[]
}
export interface Collector<T extends SamplePoint = SamplePoint> {
  id: string
  name: string
  deviceId?: string
  interval: number
  points: T[]
}
export interface SamplePoint {
  id: string
  name: string
  unit?: string
  propertyId?: string
  interval?: number
}
export interface Point extends SamplePoint {
  function: Area
  address: number
  quantity: number
  type: Codec
  endian: Order
  endianIn: Order
  unsigned: boolean
  readIndex?: number
  scaleFactor: number
  scale?: number
  min?: number
  max?: number
}
export interface Property {
  id: string
  name: string
  type: string
  unit?: string
}
export interface Reading {
  pointId: string
  raw?: string
  value?: string | number
  timestamp: number
  quality: keyof typeof qualities
  error?: string
}
export interface Diagnostic extends Reading {
  collectorId: string
  lastGoodTime?: number
}

export function createId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)),
                    b => b.toString(16).padStart(2, '0')).join('')
}
export function newPoint(): Point {
  return {
    id: createId(), name: '', function: 'HoldingRegisters', address: 0, quantity: 1,
    type: 'int16', endian: 'BIG', endianIn: 'BIG', unsigned: false, scaleFactor: 1,
  }
}
export const isBits = (area: Area) => area === 'Coils' || area === 'DiscreteInputs'
export const supportsUnsigned = (type: Codec) => ['int8', 'int16', 'int32'].includes(type)
export const validInterval = (v: number) =>
  v === 0 || (Number.isInteger(v) && v >= 100 && v <= 86400000)
export const intervalText = (v: number) => v === 0 ? '仅手动' : v + ' ms'
export const validId = (v: string) => /^[a-zA-Z0-9_-]{1,64}$/.test(v)

export function propertyOptions(properties: Property[]) {
  return properties.map(({ id, name, type, unit }) => ({
    value: id, label: [name, id, type, unit].filter(Boolean).join(' · '),
  }))
}

// Used by both the editor and the sheet preview. Offsets are always zero-based.
export function checkPoint(p: Point) {
  if (!p.name?.trim() || !validId(p.id)) return '请检查点位名称和 ID'
  if (!Object.hasOwn(areas, p.function)) return '功能区无效'
  if (!Object.hasOwn(widths, p.type) || isBits(p.function) !== (p.type === 'bits'))
    return '数据类型与功能区不符'
  if (!Number.isInteger(p.address) || p.address < 0 || p.address > 65535)
    return '零基地址应为 0 到 65535 的整数'
  if (!Number.isInteger(p.quantity) || p.quantity < 1 || p.quantity > (isBits(p.function) ? 2000 : 125)
      || p.address + p.quantity > 65536) return '数量无效或末地址超出 65535'
  if (![p.endian, p.endianIn].every(v => v === 'BIG' || v === 'LITTLE')) return '字节序和字序须为 BIG 或 LITTLE'
  if (p.unsigned && !supportsUnsigned(p.type)) return '仅 int8、int16、int32 支持无符号'
  const offset = p.readIndex ?? (p.type === 'int8' ? 1 : 0)
  if (!Number.isInteger(offset) || offset < 0 || offset + widths[p.type] > p.quantity * 2)
    return '字节偏移与数据宽度超出读取范围'
  if (widths[p.type] === 0 && (p.scaleFactor !== 1 || p.scale != null || p.min != null || p.max != null || offset))
    return '位数据和十六进制数据不支持缩放、量程和字节偏移'
  if (!Number.isFinite(p.scaleFactor) || p.scaleFactor === 0) return '缩放因子须为非零数值'
  if (p.scale != null && (!Number.isInteger(p.scale) || p.scale < 0 || p.scale > 16)) return '保留小数位数应为 0 到 16'
  if (p.min != null && p.max != null && p.min > p.max) return '量程下限不能大于上限'
  if (p.interval != null && !validInterval(p.interval)) return '周期应为 0 或 100 到 86400000 毫秒'
}

export function checkMapping(points: SamplePoint[], deviceId?: string, properties?: Property[]) {
  const mapped = new Set<string>()
  const metadata = new Map(properties?.map(p => [p.id, p]))
  for (const p of points) {
    if (!p.propertyId) continue
    if (!deviceId) return '请先在采集器中绑定设备'
    if (mapped.has(p.propertyId)) return '重复映射属性 ' + p.propertyId
    mapped.add(p.propertyId)
    if (properties) {
      const property = metadata.get(p.propertyId)
      if (!property) return '物模型中未找到属性 ' + p.propertyId
    }
  }
}

// Skip ambiguous names or occupied properties instead of silently choosing a binding.
export function matchProperties(points: SamplePoint[], properties: Property[]) {
  const used = new Set(points.map(p => p.propertyId))
  const candidates = new Map<string, Property | null>()
  for (const property of properties) {
    if (used.has(property.id)) continue
    for (const key of new Set([property.id, property.name])) {
      candidates.set(key, candidates.has(key) ? null : property)
    }
  }
  const count = new Map<string, number>()
  for (const p of points) {
    if (!p.propertyId) count.set(p.name, (count.get(p.name) ?? 0) + 1)
  }
  return points.map(p => {
    if (p.propertyId) return p
    const prop = candidates.get(p.name)
    if (!prop) return p
    const names = count.get(prop.name) ?? 0
    const ids = prop.id === prop.name ? 0 : count.get(prop.id) ?? 0
    if (names + ids > 1 || (p.unit && prop.unit && p.unit !== prop.unit)) return p
    return { ...p, propertyId: prop.id, unit: p.unit || prop.unit }
  })
}
