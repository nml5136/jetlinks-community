import { test } from 'node:test'
import assert from 'node:assert/strict'
import { bindingOf, cameraGroups, gatewayStatus, managed, stateOf, validateBinding } from '../src/model.ts'
import { readHeader } from '../src/player.ts'
import * as api from '../src/api.ts'

const row = { deviceId: 'cam-1', parentId: 'nvr-1', channelId: '01', sourceId: 'gate',
  enabled: true, version: 1730045954300, state: 'healthy', detail: null, checkedAt: 1730045954310 }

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
  station(t, () => Response.json({ status: 200, result: { permissions: [
    { id: 'video-binding', actions: ['play'] }, { id: 'another', actions: ['snapshot'] }, { id: '*', actions: ['query'] },
  ] } }))
  assert.deepEqual(await api.permissions(new AbortController().signal), {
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

test('requests are not sent when the JetLinks session is missing', async t => {
  const fetch = station(t, () => {}, null)
  await assert.rejects(api.list(new AbortController().signal), /登录/)
  assert.equal(fetch.mock.callCount(), 0)
})

test('read H.264 profile across fragmented headers without losing the first video data', async () => {
  const header = Uint8Array.of(0, 0, 0, 20, 97, 118, 99, 67, 1, 100, 0, 31, 9, 3, 1)
  for (let split = 1; split < 12; split++) {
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
