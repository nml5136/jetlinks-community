import { test } from 'node:test'
import assert from 'node:assert/strict'
import { bindingOf, cameraGroups, cameraName, filterCameras, gatewayStatus, managed, stateOf, validateBinding } from '../src/model.ts'
import { createThumbnailCache, loadThumbnail } from '../src/thumbnails.ts'
import { readHeader } from '../src/player.ts'
import { preferredMode } from '../src/mp4.ts'
import * as api from '../src/api.ts'

const row = { deviceId: 'cam-1', parentId: 'nvr-1', channelId: '01', sourceId: 'gate',
  enabled: true, version: 1730045954300, state: 'healthy', detail: null, checkedAt: 1730045954310 }

test('camera titles prefer the platform name and search keeps all binding identifiers', () => {
  const named = { ...row, deviceName: '东门 Camera' }
  const direct = { ...row, deviceName: '  ', deviceId: 'direct', parentId: null, channelId: null, sourceId: 'road' }
  assert.equal(cameraName(named), '东门 Camera')
  assert.equal(cameraName(direct), 'direct')
  assert.equal(cameraName(row), row.deviceId)
  assert.deepEqual(bindingOf(named), bindingOf(row))
  for (const keyword of [' 东门 ', 'CAMERA', 'cam-1', 'NVR-1', '01', 'gate']) {
    assert.deepEqual(filterCameras([named, direct], keyword), [named])
  }
  assert.deepEqual(filterCameras([named, direct], '  '), [named, direct])
  assert.deepEqual(filterCameras([named, direct], '西门'), [])
})

test('direct and NVR groups retain separate counts and reflect disabled / lost state', () => {
  assert.deepEqual(cameraGroups([row, { ...row, deviceId: 'cam2' }, { ...row, parentId: null }]),
    [{ id: null, count: 1 }, { id: 'nvr-1', count: 2 }])
  assert.equal(stateOf({ ...row, enabled: false }), 'disabled')
  assert.equal(stateOf({ ...row, state: 'lost' }), 'lost')
})

test('IDs, source aliases and NVR relationship must match the station contract', () => {
  const direct = bindingOf({ ...row, parentId: ' ', channelId: '' })
  assert.equal(direct.parentId, null)
  assert.equal(direct.channelId, null)
  assert.equal(validateBinding(direct, false, ['gate']), undefined)
  assert.equal(validateBinding(row, true, ['gate']), undefined)
  assert.ok(validateBinding(row, true, []))
  assert.ok(validateBinding({ ...row, parentId: row.deviceId }, true, ['gate']))
  assert.equal(validateBinding({ ...row, channelId: 'source:01' }, true, ['gate']), undefined)
  for (const key of ['deviceId', 'parentId', 'channelId']) {
    const invalidIds = ['', 'a'.repeat(65), 'x/y', 'x y']
    if (key !== 'channelId') invalidIds.push('.', '..', 'source:01')
    for (const invalid of invalidIds) {
      assert.ok(validateBinding({ ...row, [key]: invalid }, true, ['gate']))
    }
  }
})

function station(t, respond, token = 'private-test-token') {
  const before = Object.getOwnPropertyDescriptor(globalThis, 'localStorage')
  Object.defineProperty(globalThis, 'localStorage', { configurable: true, value: {
    getItem: key => key === 'X-Access-Token' ? token : null,
  } })
  t.after(() => {
    if (before) Object.defineProperty(globalThis, 'localStorage', before)
    else delete globalThis.localStorage
  })
  return t.mock.method(globalThis, 'fetch', async (url, options) => {
    assert.equal(options.headers['X-Access-Token'], token)
    assert.equal(options.redirect, 'error')
    assert.equal(options.mode, 'same-origin')
    assert.equal(options.cache, 'no-store')
    assert.ok(!url.includes(token))
    return respond(url, options)
  })
}

test('create and update strip runtime fields, delete checks the current version', async t => {
  const signal = new AbortController().signal
  const fetch = station(t, (url, options) => options.method === 'DELETE'
    ? new Response(null, { status: 204 }) : Response.json({ status: 200, result: row }))
  const saved = await api.save({ ...row, version: 0 }, true, signal)
  assert.deepEqual(await api.save(saved, false, signal), row)
  await api.remove(saved, signal)
  const requests = fetch.mock.calls.map(call => call.arguments)
  assert.deepEqual(requests.map(([url, options]) => [options.method, url]), [
    ['POST', '/media/bindings'], ['PUT', '/media/bindings/cam-1'], ['DELETE', '/media/bindings/cam-1?version=' + row.version],
  ])
  assert.deepEqual(JSON.parse(requests[0][1].body), { ...bindingOf(row), version: 0 })
  assert.deepEqual(JSON.parse(requests[1][1].body), bindingOf(row))
  assert.equal(requests[2][1].body, undefined)
})

test('play and snapshot are independent and only video-binding or wildcard actions apply', async t => {
  station(t, () => Response.json({ status: 200, result: { user: { id: 'operator' }, permissions: [
    { id: 'video-binding', actions: ['play'] }, { id: 'another', actions: ['snapshot'] }, { id: '*', actions: ['query'] },
  ] } }))
  assert.deepEqual(await api.permissions(new AbortController().signal), {
    userId: 'operator',
    bindings: new Set(['play', 'query']), gateways: new Set(['query']),
    instances: new Set(['query']), products: new Set(['query']),
  })
})

test('binary endpoint honors content type and authorization errors without following redirects', async t => {
  const signal = new AbortController().signal
  station(t, url => {
    if (url.endsWith('/cam-1/live.mp4')) return new Response('stream', { headers: { 'Content-Type': 'video/mp4' } })
    if (url.endsWith('/snapshot.jpg')) return new Response(null, { status: 403 })
    return Response.json({ status: 409, message: '通道未就绪' })
  })
  assert.equal(await (await api.live('cam-1', signal)).text(), 'stream')
  await assert.rejects(api.live('cam-2', signal), /未就绪/)
  await assert.rejects(api.snapshot('cam-1', signal), /权限/)
})

test('thumbnails use the authorized JPEG endpoint, bound concurrency and skip cancelled cards', async t => {
  const requests = []
  station(t, (url, { signal, headers }) => new Promise((resolve, reject) => {
    assert.equal(headers.Accept, 'image/jpeg')
    signal.addEventListener('abort', () => reject(signal.reason), { once: true })
    requests.push({ url, resolve, signal })
  }))
  const shown = []
  const cancel = [1, 2, 3, 4, 5].map(id => loadThumbnail('cam-' + id, image => shown.push([id, image])))
  t.after(() => cancel.forEach(stop => stop()))
  assert.equal(requests.length, 3)
  cancel[3]()
  cancel[0]()
  assert.equal(requests[0].signal.aborted, true)
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(requests.length, 4)
  assert.equal(requests[3].url, '/media/bindings/cam-5/snapshot.jpg')
  requests[1].resolve(new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } }))
  requests[2].resolve(new Response(null, { status: 403 }))
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(shown.length, 2)
  assert.equal(shown.find(([id]) => id === 2)[1].type, 'image/jpeg')
  assert.equal(shown.find(([id]) => id === 3)[1], null)
})

test('a page reuses pending, successful and failed thumbnails across layout changes and status polls', async t => {
  const cache = createThumbnailCache()
  t.after(cache.clear)
  const requests = station(t, url => url.includes('cam-1')
    ? new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } })
    : new Response(null, { status: 502 }))
  const rows = [row, { ...row, deviceId: 'cam-2' }, { ...row, deviceId: 'cam-3', enabled: false }]
  cache.sync(rows, [])
  assert.equal(requests.mock.callCount(), 0)
  cache.sync(rows, rows)
  cache.sync(rows, [])
  cache.sync(rows, rows)
  await new Promise(resolve => setImmediate(resolve))
  const first = cache.imageFor(row.deviceId)
  assert.ok(first.url.startsWith('blob:'))
  assert.equal(cache.imageFor('cam-2'), null)
  assert.equal(cache.imageFor('cam-3'), undefined)
  const lost = rows.map(item => ({ ...item, state: 'lost' }))
  const checked = rows.map(item => ({ ...item, checkedAt: item.checkedAt + 5000 }))
  cache.sync(lost, lost)
  cache.sync(checked, checked)
  cache.sync(rows, [])
  cache.sync(rows, rows)
  assert.equal(cache.imageFor(row.deviceId), first)
  assert.equal(requests.mock.callCount(), 2)
  const revoke = t.mock.method(URL, 'revokeObjectURL')
  cache.clear()
  assert.equal(revoke.mock.calls[0].arguments[0], first.url)
  assert.equal(cache.imageFor(row.deviceId), undefined)
})

test('paging captures only the current channels and keeps previously visited pages', async t => {
  const cache = createThumbnailCache()
  t.after(cache.clear)
  const requests = station(t, () => new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } }))
  const rows = Array.from({ length: 26 }, (_, i) => ({ ...row, deviceId: 'cam-' + i }))
  cache.sync(rows, rows.slice(0, 12))
  await new Promise(resolve => setImmediate(resolve))
  const first = cache.imageFor('cam-0')
  assert.ok(first.url)
  assert.equal(requests.mock.callCount(), 12)
  assert.equal(cache.imageFor('cam-25'), undefined)
  cache.sync(rows, rows.slice(24))
  await new Promise(resolve => setImmediate(resolve))
  assert.ok(cache.imageFor('cam-25').url)
  cache.sync(rows, rows.slice(0, 12))
  cache.sync(rows, [rows[25]])
  assert.equal(requests.mock.callCount(), 14)
  assert.equal(cache.imageFor('cam-0'), first)
})

test('missing idle and on-demand cards capture once, warm cards reuse existing streams', async t => {
  const cache = createThumbnailCache()
  t.after(cache.clear)
  const requests = station(t, () => new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } }))
  const cold = { ...row, pullMode: 'onDemand', keepAlive: false, state: 'idle' }
  const onDemand = { ...row, deviceId: 'cam-2', pullMode: 'onDemand', keepAlive: false }
  const warm = { ...onDemand, deviceId: 'cam-3', pullMode: 'continuous', keepAlive: true }
  const cameras = [cold, onDemand, warm]
  cache.sync(cameras, cameras)
  cache.sync(cameras, cameras)
  assert.ok(cache.loading(cold.deviceId))
  await new Promise(resolve => setImmediate(resolve))
  const first = cache.imageFor(cold.deviceId)
  assert.ok(first.url)
  cache.sync(cameras, [])
  cache.sync(cameras, cameras)
  await new Promise(resolve => setImmediate(resolve))
  cache.sync([cold, onDemand], [cold, onDemand])
  assert.equal(cache.imageFor(cold.deviceId), first)
  assert.deepEqual(requests.mock.calls.map(call => call.arguments[0]), [
    '/media/bindings/cam-1/snapshot.jpg', '/media/bindings/cam-2/snapshot.jpg',
    '/media/bindings/cam-3/snapshot.jpg?existingOnly=true',
  ])
})

const settle = () => new Promise(resolve => setImmediate(resolve))

test('reload restores the original capture time, refresh replaces it and failures preserve it', async t => {
  const stored = new Map()
  const store = {
    async get(key) { return stored.get(JSON.stringify(key)) },
    async put(key, image) { stored.set(JSON.stringify(key), image) },
    async prune() {},
  }
  let failed = false
  const requests = station(t, () => failed ? new Response(null, { status: 502 })
    : new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } }))
  const cold = { ...row, state: 'idle', pullMode: 'onDemand', keepAlive: false }
  const first = createThumbnailCache({ store })
  first.sync([cold], [cold], 'A')
  first.sync([cold], [cold], 'A')
  await settle()
  assert.equal(requests.mock.callCount(), 1)
  first.clear()
  const key = JSON.stringify(['A', row.deviceId, row.version])
  const saved = stored.get(key)
  assert.equal(await saved.blob.text(), 'jpeg')
  saved.capturedAt = 1700000000000
  const next = createThumbnailCache({ store })
  t.after(next.clear)
  next.sync([cold], [cold], 'A')
  await settle()
  const original = next.imageFor(row.deviceId)
  assert.equal(original.loadedAt, new Date(saved.capturedAt).toLocaleString('zh-CN', { hour12: false }))
  assert.equal(requests.mock.callCount(), 1)
  failed = true
  next.capture(cold)
  await settle()
  assert.equal(next.imageFor(row.deviceId), original)
  assert.equal(stored.get(key), saved)
  failed = false
  next.capture(cold)
  await settle()
  assert.notEqual(next.imageFor(row.deviceId).url, original.url)
  assert.ok(stored.get(key).capturedAt > saved.capturedAt)
  assert.equal(stored.size, 1)
  next.sync([cold], [cold], 'B')
  await settle()
  assert.equal(requests.mock.callCount(), 4)
  const rebound = { ...cold, sourceId: 'other', version: cold.version + 1 }
  next.sync([rebound], [rebound], 'B')
  await settle()
  assert.equal(requests.mock.callCount(), 5)
})

test('delayed local reads respect visibility, readiness and later downloads', async t => {
  const reads = []
  const saved = []
  const cache = createThumbnailCache({ store: {
    get() { return new Promise(resolve => reads.push(resolve)) },
    async put(key, image) { saved.push([key, image]) },
    async prune() {},
  } })
  t.after(cache.clear)
  const requests = station(t, () => new Response(null, { status: 502 }))
  cache.sync([row], [row], 'A')
  cache.sync([row], [], 'A')
  reads.shift()()
  await settle()
  const offline = { ...row, state: 'lost' }
  cache.sync([offline], [offline], 'A')
  assert.equal(requests.mock.callCount(), 0)
  cache.sync([row], [row], 'A')
  await settle()
  cache.sync([row], [row], 'A')
  assert.equal(requests.mock.callCount(), 1)
  cache.sync([row], [row], 'B')
  cache.remember(row, new Blob(['new'], { type: 'image/jpeg' }))
  const download = cache.imageFor(row.deviceId)
  reads.shift()()
  await settle()
  assert.ok(download.url)
  assert.equal(cache.imageFor(row.deviceId), download)
  assert.equal(requests.mock.callCount(), 1)
  assert.equal(saved.length, 1)
  cache.sync([row], [row], 'C')
  cache.clear()
  reads.shift()(saved[0][1])
  await settle()
  assert.equal(cache.imageFor(row.deviceId), undefined)
})

test('without IndexedDB a channel falls back to one page-local capture', async t => {
  const cache = createThumbnailCache()
  t.after(cache.clear)
  const requests = station(t, () => new Response('jpeg', { headers: { 'Content-Type': 'image/jpeg' } }))
  cache.sync([row], [row], 'A')
  await settle()
  cache.sync([row], [row], 'A')
  assert.ok(cache.imageFor(row.deviceId).url)
  assert.equal(requests.mock.callCount(), 1)
})

test('retiring a binding cancels its old thumbnail and cannot overwrite the replacement', async t => {
  const cache = createThumbnailCache()
  t.after(cache.clear)
  const requests = []
  station(t, (_, { signal }) => new Promise(resolve => requests.push({ signal, resolve })))
  const replacement = { ...row, version: row.version + 1 }
  cache.sync([row], [row])
  cache.sync([replacement], [replacement])
  assert.equal(requests.length, 2)
  assert.ok(requests[0].signal.aborted)
  requests[1].resolve(new Response('new', { headers: { 'Content-Type': 'image/jpeg' } }))
  await new Promise(resolve => setImmediate(resolve))
  const latest = cache.imageFor(row.deviceId)
  assert.ok(latest.url)
  requests[0].resolve(new Response(null, { status: 502 }))
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(cache.imageFor(row.deviceId), latest)
  cache.sync([], [])
  assert.equal(cache.imageFor(row.deviceId), undefined)
})

test('requests are not sent when the JetLinks session is missing', async t => {
  const fetch = station(t, () => {}, null)
  await assert.rejects(api.list(new AbortController().signal), /登录/)
  assert.equal(fetch.mock.callCount(), 0)
})

function box(type, ...parts) {
  const data = Buffer.concat([Buffer.alloc(4), Buffer.from(type), ...parts])
  data.writeUInt32BE(data.length)
  return data
}

function track(sample) {
  const stsd = box('stsd', Buffer.from([0,0,0,0,0,0,0,1]), sample)
  return box('trak', box('mdia', box('minf', box('stbl', stsd))))
}
const h264 = track(box('avc1', Buffer.alloc(78), box('avcC', Buffer.from([1,100,0,31,9,3,1]))))
const h265 = track(box('hvc1', Buffer.alloc(78), box('hvcC', Buffer.from('010160000000b000000000007b','hex'))))
const aac = track(box('mp4a', Buffer.alloc(28), box('esds',
  Buffer.from('00000000038080802200020004808080144015000000000159280001592805808080021588060102','hex'))))
const alaw = track(box('alaw', Buffer.alloc(28)))

test('read H.264 profile across fragmented headers without losing the first video data', async () => {
  const header = new Uint8Array(box("moov", h264))
  for (let split = 1; split < header.length; split++) {
    const reader = new ReadableStream({ start(controller) {
      controller.enqueue(header.slice(0, split))
      controller.enqueue(header.slice(split))
      controller.close()
    } }).getReader()
    const result = await readHeader(reader)
    assert.equal(result.mime, 'video/mp4; codecs="avc1.64001f"')
    assert.deepEqual(new Uint8Array(await new Blob(result.chunks).arrayBuffer()), header)
  }
  await assert.rejects(readHeader(new Blob(['unsupported']).stream().getReader()), /H.264/)
})

test('station JSON omits null direct-camera fields on both list and save', async t => {
  const direct = { deviceId: 'cam-2', sourceId: 'north', version: 20, enabled: true, state: 'unknown', checkedAt: 0 }
  station(t, (_, options) => Response.json({ status: 200, result: options.method === 'GET' ? [direct] : direct }))
  const signal = new AbortController().signal
  const normalized = { ...direct, parentId: null, channelId: null, detail: null }
  assert.deepEqual(await api.list(signal), [normalized])
  assert.deepEqual(await api.save(normalized, false, signal), normalized)
})

test('gateway rights do not grant binding actions', async t => {
  station(t, () => Response.json({ status: 200, result: { permissions: [
    { id: 'device-gateway', actions: ['query', 'save'] }, { id: 'video-binding', actions: ['query', 'play'] },
  ] } }))
  const access = await api.permissions(new AbortController().signal)
  assert.equal(access.bindings.has('save'), false)
  assert.equal(access.gateways.has('play'), false)
  assert.equal(access.gateways.has('save'), true)
})

test('gateway lifecycle uses native endpoints and discovery is explicit', async t => {
  const signal = new AbortController().signal
  const addresses = ['http://127.0.0.1/onvif/device_service']
  const fetch = station(t, url => {
    if (url === '/media/gateways') return Response.json({ status: 200, result: [{ id: 'edge-1' }] })
    if (url.endsWith('/_discover')) return Response.json({ status: 200, result: addresses })
    return new Response(null, { status: 204 })
  })
  assert.deepEqual(await api.gateways(signal), [{ id: 'edge-1' }])
  assert.equal(fetch.mock.callCount(), 1)
  await api.startOrStop('edge-1', true, signal)
  await api.sync('edge-1', signal)
  assert.deepEqual(await api.discover('edge-1', signal), addresses)
  await api.startOrStop('edge-1', false, signal)
  assert.deepEqual(fetch.mock.calls.map(({ arguments: [url, options] }) => [options.method, url]), [
    ['GET', '/media/gateways'], ['POST', '/gateway/device/edge-1/_startup'],
    ['POST', '/media/gateways/edge-1/_sync'], ['POST', '/media/gateways/edge-1/_discover'],
    ['POST', '/gateway/device/edge-1/_shutdown'],
  ])
})

test('automatic sources remain unchanged when monitoring is toggled', async t => {
  const signal = new AbortController().signal
  const automatic = { ...row, sourceId: 'gw-d5d60bfe-ecba-4748-b764-c4c1f5e0c7b4', enabled: false }
  assert.equal(managed(automatic), true)
  assert.equal(managed(row), false)
  assert.equal(managed({ ...row, sourceId: 'gw-east' }), false)
  const fetch = station(t, () => Response.json({ status: 200, result: automatic }))
  await api.save(automatic, false, signal)
  assert.equal(fetch.mock.callCount(), 1)
  assert.deepEqual(JSON.parse(fetch.mock.calls[0].arguments[1].body), bindingOf(automatic))
})

test('gateway editor uses configuration endpoints for creation, revisioned updates and deletion', async t => {
  const signal = new AbortController().signal
  const source = { id: 'site', name: '站端网关', provider: 'onvif', devices: [], refreshSeconds: 120 }
  const fetch = station(t, (_, options) => options.method === 'DELETE' ? new Response(null, { status: 204 })
    : Response.json({ status: 200, result: { ...source, version: 'snapshot' } }))
  const saved = await api.saveGateway(source, true, signal)
  const read = await api.gatewayConfig(saved.id, signal)
  await api.saveGateway({ ...read, name: '新名称' }, false, signal)
  await api.removeGateway(source.id, signal)
  const sent = fetch.mock.calls.map(call => call.arguments)
  assert.deepEqual(sent.map(([path, options]) => [options.method, path]), [
    ['POST', '/media/gateways'], ['GET', '/media/gateways/site/config'],
    ['PUT', '/media/gateways/site'], ['DELETE', '/media/gateways/site'],
  ])
  assert.deepEqual(JSON.parse(sent[0][1].body), source)
  assert.deepEqual(JSON.parse(sent[2][1].body), { ...source, version: 'snapshot', name: '新名称' })
})

test('search does not query until a keyword is entered, scopes results to the proper device or product type', async t => {
  const signal = new AbortController().signal
  const fetch = station(t, () => Response.json({ status: 200, result: { data: [{ id: 'nvr-a', name: '机房' }] } }))
  assert.deepEqual(await api.searchCandidate('gateway', '', signal), [])
  assert.equal(fetch.mock.callCount(), 0)
  assert.deepEqual(await api.searchCandidate('gateway', '机房', signal), [{ value: 'nvr-a', label: '机房 · nvr-a' }])
  await api.searchCandidate('child-product', 'camera', signal)
  await api.searchCandidate('childrenDevice', 'camera', signal)
  const sent = fetch.mock.calls.map(call => call.arguments)
  assert.equal(sent[0][0], '/device/instance/_query')
  assert.equal(sent[1][0], '/device/product/_query')
  assert.deepEqual(JSON.parse(sent[1][1].body).includes, ['id', 'name'])
  assert.equal(JSON.parse(sent[1][1].body).terms[1].value, 'child-device')
  assert.equal(sent[2][0], '/device/instance/_query')
  assert.equal(JSON.parse(sent[2][1].body).terms[1].value, 'childrenDevice')
})

test('an enabled but failed gateway can still be stopped, incomplete gateways need configuration', () => {
  const original = { registered: true, running: false }
  assert.deepEqual(gatewayStatus(original), { configured: true, enabled: false, label: '已停止' })
  assert.deepEqual(gatewayStatus({ ...original, configured: false }), { configured: false, enabled: false, label: '待配置' })
  assert.deepEqual(gatewayStatus({ ...original, enabled: true }), { configured: true, enabled: true, label: '已启用，未运行' })
  assert.deepEqual(gatewayStatus({ ...original, running: true }), { configured: true, enabled: true, label: '运行中' })
})

test('both track orders, HEVC compatibility bits, AAC object type and G.711 fallback', async () => {
  const header = async (...tracks) => {
    const bytes = box('moov', ...tracks)
    const reader = new ReadableStream({ start(controller) {
      for (const byte of bytes) controller.enqueue(Uint8Array.of(byte))
      controller.close()
    } }).getReader()
    return readHeader(reader)
  }
  const avc = await header(h264, aac)
  assert.equal(avc.mime, 'video/mp4; codecs="avc1.64001f, mp4a.40.2"')
  assert.equal(preferredMode(avc, () => true), 'native')
  const hevc = await header(aac, h265)
  assert.equal(hevc.mime, 'video/mp4; codecs="hvc1.1.6.L123.B0, mp4a.40.2"')
  assert.equal(preferredMode(hevc, () => true), 'native')
  assert.equal(preferredMode(hevc, mime => mime.includes('avc1')), 'h264')
  assert.equal(preferredMode(await header(alaw, h264), mime => mime === avc.mime), 'audio')
  assert.equal(preferredMode(await header(h265, alaw), mime => mime === hevc.mime), 'audio')
  assert.equal(preferredMode(await header(h265, alaw), () => false), 'h264')
  await assert.rejects(header(alaw), /视频轨道/)
})

test('compatible preview uses the same credentialed route and only passes the fixed conversion mode', async t => {
  const calls = []
  station(t, url => {
    calls.push(url)
    return new Response('media', { headers: { 'Content-Type': 'video/mp4' } })
  })
  for (const mode of ['native','audio','h264']) await api.live('cam-1', new AbortController().signal, mode)
  assert.deepEqual(calls, ['', '?transcode=audio', '?transcode=h264'].map(query => '/media/bindings/cam-1/live.mp4' + query))
})
