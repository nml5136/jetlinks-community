import { area, initial, type Config, type Point, type Algorithm, type Result, type Fact } from './analytics.ts'
import type { Camera } from './model.ts'

export interface Input {
  ref: string
  kind: 'sample' | 'device' | 'rtsp'
  config: Config
  start: boolean
}
export interface Definition {
  id: Algorithm
  version: string
  ready: boolean
  enabled: boolean
  models: string[]
  behavior: string
  params: string[]
}
export interface Catalog {
  algorithms: Definition[]
  models: { id: string; version: string; impl: string; file: string; size: number; valid: boolean; enabled: boolean; digest: string; license: string; shape: number[] }[]
  rtsp: boolean
  presets: { name: string; updated: number; config: Config }[]
}
export interface Task extends Result { test: boolean; ref?: string; deviceId: string; algorithm: Algorithm }
export interface RecordItem extends Fact { deviceId: string; algorithm: Algorithm; delivery: string; activeCount?: number; test: boolean }
export interface Health { started: number; node: string; active: number; device: string; limit: number; pending: number; providers: string[]; fps: number; gpu: string[] }
export const headings: Record<string, string> = {
  resources: '视频资源管理', live: '实时分析与算法调试', tasks: '分析任务管理', algorithms: '算法管理',
  models: '模型管理', meters: '仪表识别与标定', events: '分析事件记录', monitor: '推理服务监控',
}
export const samples = [
  { id: 'people', name: '人员区域入侵', algorithm: 'v01-zone-intrusion' as Algorithm, detail: '港区作业画面 · 人员检测与跟踪' },
  { id: 'dial', name: '指针压力表', algorithm: 'read-analog' as Algorithm, detail: '正压刻度 · 0 至 1 kg/cm²' },
  { id: 'digital', name: '数字显示仪', algorithm: 'read-digital' as Algorithm, detail: '电压显示 · 两位小数' },
]
export function sampleConfig(id: string, algorithm: Algorithm) {
  const c = initial(algorithm)
  if (id === 'people') c.aspect = 1280/854
  if (id === 'dial' && algorithm === 'read-analog') {
    const mark = (d: number): Point => [.51417 + .312 * Math.cos(d * Math.PI / 180), .37864 + .312 * 247/309 * Math.sin(d * Math.PI / 180)]
    c.points = [[0, 0], [1, 1], [.51417, .37864], mark(267.65), mark(38)]
    Object.assign(c, { unit: 'kg/cm²', maximum: 1, aspect: 247/309, pointId: 'PI-01' })
  } else if (id === 'digital' && algorithm === 'read-digital') {
    c.points = [[.15, .20], [.72, .32]]
    Object.assign(c, { unit: 'V', decimals: 2, pointId: 'V-01', aspect: 1 })
  } else if (algorithm.startsWith('v02') || algorithm.startsWith('v03')) c.points = [[.5, .05], [.5, .95]]
  else if (!algorithm.startsWith('read-') && !algorithm.startsWith('v08')) c.points = area()
  return c
}
export function trialCamera(label: string): Camera {
  return { deviceId: label, parentId: null, channelId: null, sourceId: '', version: 1, enabled: true,
    state: 'healthy', checkedAt: Date.now(), detail: null }
}
export function navigate(path: string) {
  const destination = '/#/' + path
  if (window.parent !== window) window.parent.location.hash = destination.slice(1)
  else window.location.assign(destination)
}
