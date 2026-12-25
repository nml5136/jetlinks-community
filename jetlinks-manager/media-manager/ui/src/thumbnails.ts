import { shallowReactive } from 'vue'
import { snapshotBlob } from './api.ts'
import { canRequestStream, type Camera } from './model.ts'
import { thumbnailStore, type StoredThumbnail } from './thumbnailStore.ts'

export interface Thumbnail {
  url: string
  loadedAt: string
}

interface Entry {
  version: number
  loading: boolean
  cancel?: () => void
  image?: Thumbnail | null // undefined before the first attempt, null after a failed capture
}

// The page owns object URLs and in-flight requests. Only the JPEG and its timestamp survive a reload.
export function createThumbnailCache(options: { store?: typeof thumbnailStore; refreshFailed?: () => void } = {}) {
  const { store = thumbnailStore, refreshFailed } = options
  const entries = shallowReactive(new Map<string, Entry>())
  let owner = ''
  let versions = new Map<string, number>()
  let visible = new Map<string, Camera>()

  function remove(id: string, entry: Entry) {
    entry.cancel?.()
    if (entry.image) URL.revokeObjectURL(entry.image.url)
    entries.delete(id)
  }

  function clear() {
    entries.forEach((entry, id) => remove(id, entry))
    owner = ''
    versions = new Map()
    visible.clear()
  }

  function show(row: Camera, saved: StoredThumbnail) {
    const { deviceId, version } = row
    const old = entries.get(deviceId)
    if (old) remove(deviceId, old)
    const image = {
      url: URL.createObjectURL(saved.blob),
      loadedAt: new Date(saved.capturedAt).toLocaleString('zh-CN', { hour12: false }),
    }
    entries.set(deviceId, { version, loading: false, image })
  }

  function remember(row: Camera, blob: Blob) {
    if (versions.get(row.deviceId) !== row.version || !blob.size) return
    const saved = { blob, capturedAt: Date.now() }
    show(row, saved)
    if (owner) void store.put([owner, row.deviceId, row.version], saved)
  }

  async function restore(row: Camera) {
    const { deviceId, version } = row
    const entry = { version, loading: true }
    entries.set(deviceId, entry)
    const saved = await store.get([owner, deviceId, version])
    // A download, account change or new binding may have replaced this lookup.
    if (entries.get(deviceId) !== entry) return
    if (saved) return show(row, saved)
    entries.set(deviceId, { version, loading: false })
    const current = visible.get(deviceId)
    if (current) capture(current, true)
  }

  // Reconcile against the complete, authorized binding list, never the current filter or page.
  function sync(cameras: Camera[], cards: Camera[], userId = '') {
    const changedUser = owner !== userId
    if (changedUser) clear()
    owner = userId
    const next = new Map(cameras.map(row => [row.deviceId, row.version]))
    if (owner && (changedUser || [...versions].some(([id, version]) => next.get(id) !== version))) {
      void store.prune(owner, next)
    }
    versions = next
    entries.forEach((entry, id) => {
      if (versions.get(id) !== entry.version) remove(id, entry)
    })
    visible = new Map(cards.map(row => [row.deviceId, row]))
    for (const row of cards) {
      if (!row.enabled) continue
      const entry = entries.get(row.deviceId)
      if (!entry && owner) void restore(row)
      else if (!entry?.loading && entry?.image === undefined) capture(row, true)
    }
  }

  function capture(row: Camera, automatic = false) {
    const { deviceId, version } = row
    const previous = entries.get(deviceId)
    if (!canRequestStream(row) || previous?.loading || versions.get(deviceId) !== version) return
    const existingOnly = automatic && row.keepAlive === true && row.state === 'healthy'
    const cancel = loadThumbnail(deviceId, blob => {
      if (blob?.size) return remember(row, blob)
      entries.set(deviceId, { version, loading: false, image: previous?.image ?? null })
      if (!automatic) refreshFailed?.()
    }, existingOnly)
    entries.set(deviceId, { version, loading: true, cancel, image: previous?.image })
  }

  const loading = (id: string) => !!entries.get(id)?.loading
  return { sync, clear, capture, remember, loading, imageFor: (id: string) => entries.get(id)?.image }
}

// ZLM starts a capture for each request. Keep manual downloads independent of this queue.
const pending = new Set<() => void>()
let active = 0

export function loadThumbnail(id: string, show: (image: Blob | null) => void, existingOnly = false) {
  const controller = new AbortController()
  let cancelled = false
  async function start() {
    pending.delete(start)
    active++
    const timeout = setTimeout(() => controller.abort(), existingOnly ? 12000 : 26000)
    try {
      const image = await snapshotBlob(id, controller.signal, existingOnly)
      if (!cancelled) show(image)
    } catch {
      if (!cancelled) show(null)
    } finally {
      clearTimeout(timeout)
      active--
      pending.values().next().value?.()
    }
  }
  if (active < 3) void start()
  else pending.add(start)
  return () => {
    cancelled = true
    pending.delete(start)
    controller.abort()
  }
}
