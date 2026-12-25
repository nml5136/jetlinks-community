import type { PlaybackMode } from './mp4.ts'
import type { GatewayConfig } from './gatewayConfig.ts'
import { bindingOf, type Binding, type Camera, type Gateway, type Model, type PullMode } from './model.ts'

const base = '/media/bindings'
const path = (deviceId: string) => base + '/' + encodeURIComponent(deviceId)
const tokenKey = 'X-Access-Token'

// Both the API and media bytes come from the same station. Never put a platform token in a player URL.
export async function request(url: string, signal: AbortSignal, accept = 'application/json', method = 'GET', data?: object) {
  const token = localStorage.getItem(tokenKey)
  if (!token) throw new Error('请登录 JetLinks 后重新打开页面')
  const response = await fetch(url, {
    method, signal, mode: 'same-origin', redirect: 'error', cache: 'no-store',
    headers: { [tokenKey]: token, Accept: accept, 'Content-Type': 'application/json' },
    body: data ? JSON.stringify(data) : undefined,
  })
  if (response.status === 401) throw new Error('登录已失效，请重新登录')
  if (response.status === 403) throw new Error('没有执行该操作的权限')
  const type = response.headers.get('Content-Type')?.split(';')[0].trim().toLowerCase()
  if (response.ok && (type === accept || (method !== 'GET' && !type))) return response
  const failure = type === 'application/json' ? await response.json() : null
  throw new Error(failure?.message || (response.ok ? '服务返回了错误的数据格式' : '请求失败（' + response.status + '）'))
}

export async function json<T>(url: string, signal: AbortSignal, method?: string, data?: object): Promise<T> {
  const response = await request(url, signal, 'application/json', method, data)
  const text = await response.text()
  if (!text && (method === 'DELETE' || method === 'POST' && !data)) return undefined as T
  const result = JSON.parse(text)
  if (result.status !== 200) throw new Error(result.message || '请求未成功，请刷新后重试')
  return result.result
}

interface Permission { id: string; actions: string[] }
export async function permissions(signal: AbortSignal) {
  const me = await json<{ user?: { id: string }; permissions: Permission[] }>('/authorize/me', signal)
  const actions = (id: string) => new Set(me.permissions.filter(p => p.id === id || p.id === '*').flatMap(p => p.actions))
  return {
    userId: me.user?.id ?? '',
    bindings: actions('video-binding'), gateways: actions('device-gateway'),
    instances: actions('device-instance'), products: actions('device-product'),
  }
}

// Station JSON omits nulls. Keep a direct camera distinct from the all-groups filter.
type Row = Omit<Camera, 'parentId' | 'channelId' | 'detail'> & Partial<Pick<Camera, 'parentId' | 'channelId' | 'detail'>>
const camera = (row: Row): Camera => ({ parentId: null, channelId: null, detail: null, ...row })

export const list = async (signal: AbortSignal) => (await json<Row[]>(base, signal)).map(camera)
export const sources = (signal: AbortSignal) => json<string[]>('/media/sources', signal)
export const save = (data: Binding, create: boolean, signal: AbortSignal) => create
  ? json<Row>(base, signal, 'POST', { ...bindingOf(data), pullMode: data.pullMode }).then(camera)
  : json<Row>(path(data.deviceId), signal, 'PUT', bindingOf(data)).then(camera)
export const setPullMode = (item: Binding, mode: PullMode, signal: AbortSignal) =>
  json<Row>(path(item.deviceId) + '/pull-mode?version=' + item.version + '&mode=' + mode, signal, 'PUT').then(camera)
export const remove = (item: Binding, signal: AbortSignal) =>
  json<void>(path(item.deviceId) + '?version=' + item.version, signal, 'DELETE')
export const live = (id: string, signal: AbortSignal, mode: PlaybackMode = 'native') =>
  request(path(id) + '/live.mp4' + (mode === 'native' ? '' : '?transcode=' + mode), signal, 'video/mp4')

export async function snapshotBlob(id: string, signal: AbortSignal, existingOnly = false) {
  const response = await request(path(id) + '/snapshot.jpg' + (existingOnly ? '?existingOnly=true' : ''), signal, 'image/jpeg')
  return response.blob()
}

export async function snapshot(id: string, signal: AbortSignal) {
  const blob = await snapshotBlob(id, signal)
  download(blob, id + '-' + Date.now() + '.jpg')
  return blob
}

export async function model(kind: Model, signal: AbortSignal) {
  const result = await json<object>('/media/models/' + kind, signal)
  download(new Blob([JSON.stringify(result, null, 2)], { type: 'application/json' }), kind + '.json')
}

function download(file: Blob, name: string) {
  const link = document.createElement('a')
  link.download = name
  link.href = URL.createObjectURL(file)
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}

const gatewayPath = (id: string) => '/media/gateways/' + encodeURIComponent(id)
export const gateways = (signal: AbortSignal) => json<Gateway[]>('/media/gateways', signal)
export const gatewayConfig = (id: string, signal: AbortSignal) =>
  json<GatewayConfig>(gatewayPath(id) + '/config', signal)
export const saveGateway = (config: GatewayConfig, create: boolean, signal: AbortSignal) => create
  ? json<GatewayConfig>('/media/gateways', signal, 'POST', config)
  : json<GatewayConfig>(gatewayPath(config.id), signal, 'PUT', config)
export const removeGateway = (id: string, signal: AbortSignal) => json<void>(gatewayPath(id), signal, 'DELETE')
export const startOrStop = (id: string, start: boolean, signal: AbortSignal) =>
  json<void>('/gateway/device/' + encodeURIComponent(id) + (start ? '/_startup' : '/_shutdown'), signal, 'POST')
export const sync = (id: string, signal: AbortSignal) => json<void>(gatewayPath(id) + '/_sync', signal, 'POST')
export const discover = (id: string, signal: AbortSignal) => json<string[]>(gatewayPath(id) + '/_discover', signal, 'POST')

export type Lookup = 'gateway' | 'device' | 'childrenDevice' | 'child-product'
interface Candidate { id: string; name: string }
export async function searchCandidate(kind: Lookup, keyword: string, signal: AbortSignal) {
  const term = keyword.trim()
  if (!term) return []
  const product = kind === 'child-product'
  const target = product ? '/device/product/_query' : '/device/instance/_query'
  const terms = product
    ? [{ column: 'state', value: 1 }, { column: 'accessProvider', value: 'child-device' },
      { column: 'deviceType', value: 'childrenDevice' }]
    : [{ column: 'state$in', value: ['online', 'offline'] }, { column: 'deviceType', value: kind }]
  const page = await json<{ data: Candidate[] }>(target, signal, 'POST', {
    pageIndex: 0, pageSize: 20, includes: ['id', 'name'],
    terms: [...terms, { terms: [
      { column: 'id', termType: 'like', value: '%' + term + '%' },
      { column: 'name', termType: 'like', type: 'or', value: '%' + term + '%' },
    ] }],
  })
  return page.data.map(item => ({ value: item.id, label: item.name + ' · ' + item.id }))
}
