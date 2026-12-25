export const pullModes = { onDemand: '按需拉流', continuous: '持续拉流', hybrid: '混合模式' } as const
export type PullMode = keyof typeof pullModes
export const pullModeOptions = Object.entries(pullModes).map(([value, label]) => ({ value, label }))
export const pullModeHints = {
  onDemand: '预览、截图或分析任务用流时启动，无人使用时释放。',
  continuous: '即使无人观看也保持拉流，持续检测视频信号。',
  hybrid: '有正式 AI 分析任务时保持拉流，其他时间按需启动。',
}

export interface Binding {
  deviceId: string
  parentId: string | null
  channelId: string | null
  sourceId: string
  enabled: boolean
  version: number
  pullMode?: PullMode
}

export const states = {
  unknown: { label: '待检测', status: 'processing' },
  idle: { label: '空闲', status: 'default' },
  healthy: { label: '拉流正常', status: 'success' },
  lost: { label: '拉流失联', status: 'error' },
  disabled: { label: '已停用', status: 'default' },
} as const

export interface Camera extends Binding {
  keepAlive?: boolean
  deviceName?: string | null
  state: Exclude<keyof typeof states, 'disabled'>
  detail: string | null
  checkedAt: number
}

export const models = { camera: '直连摄像机', nvr: '录像机（NVR）', child: 'NVR 子摄像机', analytics: 'AI 分析扩展（合并到摄像机）' }
export type Model = keyof typeof models

export const stateOf = (camera: Camera) => camera.enabled ? camera.state : 'disabled'
export const canRequestStream = (camera: Camera) => camera.enabled && (camera.state === 'healthy' || camera.state === 'idle')

export const cameraName = (camera: Camera) => camera.deviceName?.trim() || camera.deviceId

export function filterCameras(cameras: Camera[], keyword: string) {
  const text = keyword.trim().toLowerCase()
  return text ? cameras.filter(row => [row.deviceName, row.deviceId, row.channelId, row.sourceId, row.parentId]
    .some(value => value?.toLowerCase().includes(text))) : cameras
}

// The list also contains runtime health fields. Never echo these in a write.
export function bindingOf(item: Binding): Binding {
  const { deviceId, parentId, channelId, sourceId, enabled, version } = item
  return { deviceId: deviceId.trim(), parentId: parentId?.trim() || null,
    channelId: channelId?.trim() || null, sourceId, enabled, version }
}

const validId = (id: string) => /^[a-zA-Z0-9_.-]{1,64}$/.test(id) && id !== '.' && id !== '..'
export function validateBinding(data: Binding, child: boolean, sources: string[]) {
  const hint = '须为 1–64 位字母、数字、下划线、连字符或点，不能单独使用 . 或 ..'
  if (!validId(data.deviceId)) return '摄像机设备 ID ' + hint
  if (child) {
    if (!validId(data.parentId ?? '')) return 'NVR 设备 ID ' + hint
    if (data.parentId === data.deviceId) return 'NVR 与摄像机须使用不同的设备 ID'
    if (!/^[a-zA-Z0-9_.:-]{1,64}$/.test(data.channelId ?? '')) {
      return '通道 ID 须为 1–64 位字母、数字、下划线、连字符、点或冒号'
    }
  }
  if (!sources.includes(data.sourceId)) return '请选择可用的 RTSP 视频源'
}

export function cameraGroups(cameras: Camera[]) {
  const counts = new Map<string | null, number>()
  for (const row of cameras) {
    const key = row.parentId || null
    counts.set(key, (counts.get(key) ?? 0) + 1)
  }
  return [...counts].sort(([a], [b]) => !a ? -1 : !b ? 1 : a.localeCompare(b, 'zh-CN', { numeric: true }))
    .map(([id, count]) => ({ id, count }))
}

export interface GatewayChannel {
  channelId: string
  name: string
  deviceId?: string | null
  online: boolean
  status: string
}

export interface GatewayDevice {
  deviceId: string
  nvr: boolean
  status: string
  updatedAt: number
  channels: GatewayChannel[]
}

export interface Gateway {
  id: string
  name: string
  provider: 'onvif' | 'gb28181-2016'
  registered: boolean
  configured?: boolean
  enabled?: boolean
  running: boolean
  devices: GatewayDevice[]
}

export function gatewayStatus(gateway: Gateway) {
  const configured = gateway.configured ?? gateway.registered
  const enabled = !!(gateway.enabled || gateway.running)
  const label = !configured ? '待配置' : gateway.running ? '运行中' : enabled ? '已启用，未运行' : '已停止'
  return { configured, enabled, label }
}

export const protocolNames = { onvif: 'ONVIF', 'gb28181-2016': '国标 GB/T 28181' }
// Match ZlmClient.isGatewayAlias. A manually configured alias such as gw-east remains editable.
export const managed = (item: Binding) => /^gw-[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(item.sourceId)
