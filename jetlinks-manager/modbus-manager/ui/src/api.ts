import type { Driver } from './drivers'
import type { Channel, Diagnostic, Property, Reading } from './model'

const tokenKey = 'X-Access-Token'
const root = '/data-collect/channels'

// Same-origin Community UI. Never attach the platform token to a URL from the menu or query string.
async function request<T>(path: string, method = 'GET', body?: unknown, signal?: AbortSignal): Promise<T> {
  const token = localStorage.getItem(tokenKey)
  if (!token) throw new Error('请先登录 JetLinks 后重新打开页面')
  const response = await fetch(path, {
    method, signal, mode: 'same-origin', redirect: 'error', cache: 'no-store',
    headers: { [tokenKey]: token, Accept: 'application/json', 'Content-Type': 'application/json' },
    body: body == null ? undefined : JSON.stringify(body),
  })
  if (response.status === 401) throw new Error('登录已失效，请重新登录')
  const text = await response.text()
  if (!text && response.ok && method === 'DELETE') return undefined as T
  const data = text ? JSON.parse(text) : {}
  if (!response.ok || data.status !== 200)
    throw new Error(data.message || '请求失败（' + response.status + '）')
  return data.result
}

interface Permission { id: string; actions: string[] }

export async function permissions() {
  const me = await request<{ permissions: Permission[] }>('/authorize/me')
  return new Set(me.permissions.filter(p => p.id === 'modbus-channel' || p.id === '*')
    .flatMap(p => p.actions))
}
export const providers = () => request<Driver[]>('/data-collect/providers')
export const list = () => request<Channel[]>(root)
export const save = (channel: Channel, create: boolean) => create
  ? request<Channel>(root, 'POST', channel)
  : request<Channel>(root + '/' + channel.id, 'PUT', channel)
export const remove = (channel: Channel) =>
  request<void>(root + '/' + channel.id + '?version=' + channel.version, 'DELETE')
export const properties = (deviceId: string, signal: AbortSignal) =>
  request<Property[]>('/data-collect/devices/' + encodeURIComponent(deviceId) + '/properties', 'GET', undefined, signal)
export const diagnostics = (channelId: string, signal: AbortSignal) =>
  request<Diagnostic[]>(root + '/' + channelId + '/diagnostics', 'GET', undefined, signal)
export const read = (channelId: string, collectorId: string, pointIds: string[], signal: AbortSignal) =>
  request<Reading[]>(root + '/' + channelId + '/collectors/' + collectorId + '/_read', 'POST', pointIds, signal)
