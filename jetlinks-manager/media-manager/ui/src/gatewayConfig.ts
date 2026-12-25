import type { Gateway } from './model.ts'

export interface EndpointConfig {
  deviceId: string
  externalId?: string
  endpoint?: string
  username?: string
  password?: string
  passwordSet?: boolean
  clearPassword?: boolean
  childProductId?: string
  autoCreate: boolean
  children: Record<string, string>
}

export interface GatewayConfig {
  id: string
  name: string
  provider: Gateway['provider']
  version?: string
  description?: string
  bindIp?: string
  port?: number
  advertisedIp?: string
  advertisedPort?: number
  zlm?: { baseUrl: string; app: string; secret?: string; secretSet?: boolean }
  mediaIp?: string
  platformId?: string
  domain?: string
  keepaliveSeconds?: number
  refreshSeconds: number
  devices: EndpointConfig[]
}

export interface EndpointDraft extends Omit<EndpointConfig, 'children'> {
  nvr: boolean
  mappings: { channelId: string; deviceId: string }[]
  originalId?: string
  originalAddress?: string
  originalUsername?: string
  originalExternalId?: string
}

export interface GatewayDraft extends Omit<GatewayConfig, 'devices' | 'zlm'> {
  ownServer: boolean
  server: { baseUrl: string; app: string; secret?: string; secretSet: boolean }
  originalServer?: string
  devices: EndpointDraft[]
}

export function deviceDraft(source?: EndpointConfig): EndpointDraft {
  return {
    deviceId: source?.deviceId ?? '',
    originalId: source?.deviceId,
    originalAddress: source?.endpoint,
    originalUsername: source?.username,
    originalExternalId: source?.externalId,
    externalId: source?.externalId,
    endpoint: source?.endpoint,
    username: source?.username,
    passwordSet: !!source?.passwordSet,
    nvr: !!source?.childProductId,
    childProductId: source?.childProductId,
    autoCreate: source?.autoCreate ?? true,
    mappings: Object.entries(source?.children ?? {}).map(([channelId, deviceId]) => ({ channelId, deviceId })),
  }
}

export function gatewayDraft(source?: GatewayConfig): GatewayDraft {
  return {
    id: source?.id ?? '',
    name: source?.name ?? '',
    provider: source?.provider ?? 'gb28181-2016',
    description: source?.description,
    version: source?.version,
    bindIp: source?.bindIp,
    port: source?.port ?? 5060,
    mediaIp: source?.mediaIp,
    advertisedIp: source?.advertisedIp,
    advertisedPort: source?.advertisedPort || undefined,
    originalServer: source?.zlm?.baseUrl,
    ownServer: !!source?.zlm,
    server: {
      baseUrl: source?.zlm?.baseUrl ?? '', app: source?.zlm?.app ?? 'jetlinks', secretSet: !!source?.zlm?.secretSet,
    },
    domain: source?.domain,
    platformId: source?.platformId,
    keepaliveSeconds: source?.keepaliveSeconds ?? 180,
    refreshSeconds: source?.refreshSeconds ?? 120,
    devices: (source?.devices ?? []).map(deviceDraft),
  }
}

export function addAddress(draft: GatewayDraft, address: string) {
  const existing = draft.devices.findIndex(d => d.endpoint === address)
  if (existing !== -1) return existing
  return draft.devices.push({ ...deviceDraft(), endpoint: address }) - 1
}

export function changedServer(draft: GatewayDraft) {
  return draft.originalServer !== (draft.ownServer ? draft.server.baseUrl.trim().replace(/\/+$/, '') : undefined)
}

export function credentialChanged(draft: GatewayDraft, device: EndpointDraft) {
  if (!device.passwordSet) return false
  if (device.originalId !== device.deviceId.trim()) return true
  return draft.provider === 'gb28181-2016'
    ? device.originalExternalId !== device.externalId?.trim()
    : device.originalAddress !== device.endpoint?.trim()
      || (device.originalUsername ?? '') !== (device.username?.trim() ?? '') || changedServer(draft)
}

// Send only protocol-specific, writable fields. An omitted password retains the station secret.
export function gatewayPayload(draft: GatewayDraft, create: boolean): GatewayConfig {
  const gb = draft.provider === 'gb28181-2016'
  return {
    id: draft.id.trim(), name: draft.name.trim(), provider: draft.provider,
    ...(create ? {} : { version: draft.version }),
    description: draft.description?.trim() ?? '',
    bindIp: draft.bindIp?.trim() || undefined,
    refreshSeconds: draft.refreshSeconds,
    ...(draft.ownServer ? { zlm: {
      baseUrl: draft.server.baseUrl.trim(), app: draft.server.app.trim(),
      ...(draft.server.secret ? { secret: draft.server.secret } : {}),
    } } : {}),
    ...(gb ? {
      port: draft.port, advertisedPort: draft.advertisedPort || 0, advertisedIp: draft.advertisedIp?.trim(), mediaIp: draft.mediaIp?.trim(),
      platformId: draft.platformId?.trim(), domain: draft.domain?.trim(), keepaliveSeconds: draft.keepaliveSeconds,
    } : {}),
    devices: draft.devices.map(device => ({
      deviceId: device.deviceId.trim(),
      ...(gb ? { externalId: device.externalId?.trim() }
        : { endpoint: device.endpoint?.trim(), username: device.username?.trim() ?? '' }),
      ...(device.clearPassword && !gb ? { clearPassword: true } : device.password ? { password: device.password } : {}),
      ...(device.nvr ? { childProductId: device.childProductId?.trim() } : {}),
      autoCreate: device.nvr && device.autoCreate,
      children: device.nvr
        ? Object.fromEntries(device.mappings.map(m => [m.channelId.trim(), m.deviceId.trim()]))
        : {},
    })),
  }
}

const id = /^[a-zA-Z0-9_-]{1,64}$/
const nationalId = /^\d{20}$/
const ip = (text?: string) => {
  const parts = text?.trim().split('.')
  return parts?.length === 4 && parts.every(part => /^\d{1,3}$/.test(part) && Number(part) <= 255)
}
const endpoint = (value: string) => {
  try {
    const url = new URL(value)
    return /^https?:\/\//i.test(value) && !/[\s\\?#]/.test(value) && !url.username && !url.password && url.port !== '0'
  } catch {
    return false
  }
}

export function checkGateway(draft: GatewayDraft) {
  if (!id.test(draft.id.trim())) return '网关 ID 须为 1–64 位字母、数字、下划线或连字符'
  if (!draft.name.trim() || draft.name.trim().length > 64) return '请填写不超过 64 字的网关名称'
  if ((draft.description?.length ?? 0) > 255) return '说明不能超过 255 字'
  if (!Number.isInteger(draft.refreshSeconds) || draft.refreshSeconds < 5 || draft.refreshSeconds > 86400)
    return '目录同步间隔须为 5–86400 秒'
  if (draft.ownServer) {
    if (!endpoint(draft.server.baseUrl.trim())) return '请填写不含凭据、查询参数或片段的 HTTP(S) 媒体服务地址'
    if (!/^[a-zA-Z0-9_-][a-zA-Z0-9_.-]*$/.test(draft.server.app.trim())) return '请填写有效的媒体应用名'
    if ((!draft.server.secretSet || changedServer(draft)) && !draft.server.secret?.trim()) return '请填写此媒体服务的 API 密钥'
  }
  if (draft.provider === 'onvif') {
    if (draft.bindIp?.trim() && !ip(draft.bindIp)) return '请填写用于发现设备的本机 IPv4 地址，或留空'
    return
  }
  if (!nationalId.test(draft.platformId?.trim() ?? '')) return '请输入 20 位国标平台编号'
  if (!/^[a-zA-Z0-9.-]{1,128}$/.test(draft.domain?.trim() ?? '')) return '请填写 SIP 域，可使用字母、数字、点和连字符'
  if (!ip(draft.bindIp) || !ip(draft.advertisedIp) || !ip(draft.mediaIp)) return '请填写有效的 SIP 监听、对外信令和媒体接收 IPv4 地址'
  if (!draft.port || !Number.isInteger(draft.port) || draft.port < 1 || draft.port > 65535) return 'SIP 端口须为 1–65535'
  if (draft.advertisedPort != null && (!Number.isInteger(draft.advertisedPort) || draft.advertisedPort < 0 || draft.advertisedPort > 65535))
    return 'SIP 对外端口须为 0–65535'
  if (!Number.isInteger(draft.keepaliveSeconds) || !draft.keepaliveSeconds || draft.keepaliveSeconds < 1 || draft.keepaliveSeconds > 86400)
    return '心跳超时时间须为 1–86400 秒'
}

export function checkDevices(draft: GatewayDraft) {
  const gb = draft.provider === 'gb28181-2016'
  const devices = new Set<string>()
  const addresses = new Set<string>()
  for (const [index, device] of draft.devices.entries()) {
    const fail = (message: string) => ({ index, message: '设备 ' + (index + 1) + '，' + message })
    const key = device.deviceId.trim()
    if (!id.test(key)) return fail('设备 ID 须为 1–64 位字母、数字、下划线或连字符')
    if (devices.has(key)) return fail('平台设备 ID 重复')
    devices.add(key)
    const address = (gb ? device.externalId : device.endpoint)?.trim() ?? ''
    if (gb) {
      if (!nationalId.test(address)) return fail('请输入 20 位国标设备编号')
      if (!device.password?.trim() && (!device.passwordSet || credentialChanged(draft, device))) return fail('请输入国标接入密码')
    } else if (!endpoint(address)) {
      return fail('请填写不含凭据、查询参数或片段的 HTTP(S) 设备服务地址')
    }
    if (!gb && device.password && !device.username?.trim()) return fail('使用密码时请输入 ONVIF 用户名')
    if (!gb && /[:\u0000-\u001f\u007f]/.test(device.username ?? '')) return fail('ONVIF 用户名不能包含冒号或控制字符')
    if (!gb && credentialChanged(draft, device) && !device.password && !device.clearPassword)
      return fail('设备认证或媒体服务已变更，请重新输入密码或清除旧密码')
    if (addresses.has(address)) return fail(gb ? '国标设备编号重复' : '设备服务地址重复')
    addresses.add(address)
    if (!device.nvr) continue
    if (!id.test(device.childProductId?.trim() ?? '')) return fail('请选择或输入已发布的子设备产品 ID')
    const channels = new Set<string>()
    for (const mapping of device.mappings) {
      const channel = mapping.channelId.trim()
      const child = mapping.deviceId.trim()
      if (gb && !nationalId.test(channel)) return fail('国标通道 ID 应为 20 位数字')
      if (!/^[a-zA-Z0-9_.:-]{1,64}$/.test(channel) || !id.test(child)) return fail('请填写有效的通道 ID 和子设备 ID')
      if (channels.has(channel)) return fail('同一 NVR 的通道 ID 不能重复')
      if (devices.has(child)) return fail('子设备 ID 重复或与接入设备冲突')
      channels.add(channel)
      devices.add(child)
    }
  }
}
