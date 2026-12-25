export const algorithms = {
  'v01-zone-intrusion': '人员区域入侵',
  'v05-zone-dwell': '人员长时间停留',
  'v04-crowd-density': '区域人员聚集',
  'v06-duty-absence': '岗位离岗',
  'v02-line-crossing': '人员越线',
  'v03-line-counting': '越线计数',
  'v08-video-health': '画面质量诊断',
  'read-analog': '指针表读数',
  'read-digital': '数字显示仪读数',
} as const
export type Algorithm = keyof typeof algorithms
export type Point = [number, number]
export interface Config {
  algorithm: Algorithm
  points: Point[]
  aspect: number
  score: number
  count: number
  duration: number
  pointId: string
  unit: string
  minimum: number
  maximum: number
  clockwise: boolean
  high?: number
  low?: number
  decimals?: number
}
export function initial(algorithm: Algorithm): Config {
  return {
    algorithm, points: [], aspect: 16 / 9, score: 0.5, count: 3,
    duration: ['v05-zone-dwell', 'v06-duty-absence'].includes(algorithm) ? 5000 : 1000,
    pointId: 'M01', unit: 'MPa', minimum: 0, maximum: 1.6, clockwise: true,
  }
}
export const area = (): Point[] => [[0, 0], [1, 0], [1, 1], [0, 1]]
export function rectangle([a, b]: Point[]) {
  return { x: Math.min(a[0], b[0]), y: Math.min(a[1], b[1]), width: Math.abs(a[0] - b[0]), height: Math.abs(a[1] - b[1]) }
}
export function position(clientX: number, clientY: number, rect: DOMRect): Point {
  const clamp = (n: number) => Math.round(Math.max(0, Math.min(n, 1)) * 100000) / 100000
  return [clamp((clientX - rect.left) / rect.width), clamp((clientY - rect.top) / rect.height)]
}

export interface Fact {
  eventId: string
  activeCount?: number
  occurredAt: number
  phase: string
  pointId?: string
  quality?: string
  reasonCode?: string
  value?: number
  unit?: string
  frameId: string
  rawText?: string
  angle?: number
}
export interface Result {
  id: string
  enabled?: boolean
  version: number
  config: Config
  status: string
  stats: { framesProcessed: number; actualFps?: number; inferLatencyMsAvg?: number; eventsEmitted?: number; streamHealth?: string; lastReadingError?: string }
  pending?: number
  frame: { frameId?: string; capturedAt?: number; provider?: string; detections: { cls: string; score: number; bboxNorm: number[]; trackId?: number }[] }
  events: Fact[]
}
export const phaseNames: Record<string, string> = {
  reading: '读数', open: '触发', recover: '恢复', count: '计数', jump: '读数跳变', quality_unreadable: '不可读',
}
const reasons: Record<string, string> = {
  DECIMAL_AMBIGUOUS: '小数位不符，请调整选框或位数', NO_NUMERIC: '未识别到数字',
  ANGLE_OUTSIDE_SCALE: '指针超出标定量程', VIEW_MISMATCH: '画面比例已变化，请重新标定',
  SIGN_AMBIGUOUS: '数字或符号有歧义，请缩小选框', UNIT_CONFLICT: '显示单位与标定不符',
  EMPTY: '未识别到内容', ERROR_CODE: '仪表显示错误代码',
  AMBIGUOUS_OCR: '数字或单位不明确', STALE_FRAME: '画面过期', POINTER_NOT_FOUND: '未找到指针',
}
export function readingText(fact?: Fact) {
  if (!fact) return '等待读数'
  if (fact.quality !== 'GOOD' || !Number.isFinite(fact.value)) return '无有效读数 · ' + (reasons[fact.reasonCode || ''] || fact.reasonCode || fact.quality || '未知')
  return fact.value + ' ' + fact.unit
}
