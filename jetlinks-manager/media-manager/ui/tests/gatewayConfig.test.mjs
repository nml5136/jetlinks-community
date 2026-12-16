import { test } from 'node:test'
import assert from 'node:assert/strict'
import { addAddress, checkDevices, checkGateway, deviceDraft, gatewayDraft, gatewayPayload } from '../src/gatewayConfig.ts'

const onvif = {
  id: 'office', name: '园区', provider: 'onvif', version: 'original',
  devices: [{
    deviceId: 'nvr', endpoint: 'http://127.0.0.1/onvif/device_service',
    passwordSet: true, username: 'operator', childProductId: 'camera', autoCreate: true, children: { 'cam:1': 'entrance' },
  }],
}
const zlm = { baseUrl: 'http://127.0.0.1:8080', app: 'jetlinks', secretSet: true }
const national = {
  id: 'site', name: '站端', provider: 'gb28181-2016', version: 'previous',
  platformId: '34020000002000000001', domain: '3402000000', bindIp: '0.0.0.0',
  advertisedIp: '10.0.0.1', mediaIp: '10.0.0.2', devices: [],
}

test('create either protocol before devices have been added and preserve SIP defaults', () => {
  for (const provider of ['onvif', 'gb28181-2016']) {
    const draft = gatewayDraft({ ...national, provider })
    assert.equal(checkGateway(draft), undefined)
    assert.equal(checkDevices(draft), undefined)
    const payload = gatewayPayload(draft, true)
    assert.equal('version' in payload, false)
    assert.equal(payload.refreshSeconds, 120)
    assert.deepEqual(payload.devices, [])
    assert.equal('platformId' in payload, provider !== 'onvif')
    if (provider !== 'onvif') {
      assert.equal(payload.port, 5060)
      assert.equal(payload.advertisedPort, 0)
      assert.equal(payload.keepaliveSeconds, 180)
      draft.advertisedPort = 15060
      assert.equal(gatewayPayload(draft, false).advertisedPort, 15060)
    }
  }
})

test('edit a stored NVR with masked secrets without replaying read-only or hidden fields', () => {
  const draft = gatewayDraft({ ...onvif, zlm: { ...zlm, secret: 'must-not-be-read' },
    devices: [{ ...onvif.devices[0], password: 'must-not-be-read' }] })
  assert.equal(checkGateway(draft), undefined)
  assert.equal(checkDevices(draft), undefined)
  const payload = gatewayPayload(draft, false)
  assert.equal(payload.version, 'original')
  assert.equal(JSON.stringify(draft).includes('must-not-be-read'), false)
  assert.equal(JSON.stringify(payload).includes('Set'), false)
  assert.deepEqual(payload.zlm, { baseUrl: zlm.baseUrl, app: 'jetlinks' })
  assert.deepEqual(payload.devices[0].children, { 'cam:1': 'entrance' })
  draft.devices[0].nvr = false
  assert.equal('childProductId' in gatewayPayload(draft, false).devices[0], false)
  assert.deepEqual(gatewayPayload(draft, false).devices[0].children, {})
})

test('ONVIF target changes require password replacement or explicit removal', () => {
  for (const change of [
    d => { d.devices[0].endpoint = 'http://127.0.0.2/onvif/device_service' },
    d => { d.devices[0].username = 'changed' },
    d => { d.ownServer = false },
    d => { d.server.baseUrl = 'http://127.0.0.2' },
  ]) {
    const draft = gatewayDraft({ ...onvif, zlm })
    change(draft)
    assert.match(checkDevices(draft).message, /密码/)
    draft.devices[0].password = 'input'
    assert.equal(checkDevices(draft), undefined)
    draft.devices[0].clearPassword = true
    assert.equal(checkDevices(draft), undefined)
    const out = gatewayPayload(draft, false).devices[0]
    assert.equal(out.clearPassword, true)
    assert.equal('password' in out, false)
  }
  const draft = gatewayDraft(onvif)
  draft.ownServer = true
  draft.server.baseUrl = zlm.baseUrl
  assert.match(checkGateway(draft), /密钥/)
  draft.server.secret = 'new-key'
  assert.equal(checkGateway(draft), undefined)
  assert.equal(gatewayPayload(draft, false).zlm.secret, 'new-key')
  assert.match(checkDevices(draft).message, /密码/)
})

test('ONVIF discovery prefills a device once and does not alter another existing record', () => {
  const draft = gatewayDraft(onvif)
  const uri = 'http://10.0.1.1/onvif/device_service'
  assert.equal(addAddress(draft, uri), 1)
  assert.equal(addAddress(draft, uri), 1)
  assert.equal(draft.devices.length, 2)
  assert.match(checkDevices(draft).message, /设备 ID/)
  draft.devices[1].deviceId = 'cam'
  assert.equal(checkDevices(draft), undefined)
  draft.devices[1].endpoint = 'http://username:password@10.0.1.1/'
  assert.match(checkDevices(draft).message, /HTTP/)
  assert.equal(onvif.devices.length, 1)
})

test('NVR map rejects collisions before converting rows to a dictionary', () => {
  const draft = gatewayDraft(onvif)
  const mappings = draft.devices[0].mappings
  mappings.push({ channelId: 'cam:1', deviceId: 'other' })
  assert.match(checkDevices(draft).message, /通道 ID/)
  mappings[1] = { channelId: 'cam:2', deviceId: 'entrance' }
  assert.match(checkDevices(draft).message, /子设备/)
  mappings[1].deviceId = 'hall'
  assert.equal(checkDevices(draft), undefined)
  draft.devices[0].autoCreate = false
  const nvr = gatewayPayload(draft, false).devices[0]
  assert.equal(nvr.autoCreate, false)
  assert.deepEqual(nvr.children, { 'cam:1': 'entrance', 'cam:2': 'hall' })
})

test('GB identifiers, password rules, IPv4 and timing ranges match station validation', () => {
  const draft = gatewayDraft(national)
  draft.devices.push(deviceDraft({ deviceId: 'gate', externalId: '34020000001320000001', passwordSet: true }))
  assert.equal(checkDevices(draft), undefined)
  draft.devices[0].externalId = '34020000001320000002'
  assert.match(checkDevices(draft).message, /密码/)
  draft.devices[0].password = 'new'
  assert.equal(checkDevices(draft), undefined)
  draft.devices[0].nvr = true
  draft.devices[0].childProductId = 'cam'
  draft.devices[0].mappings.push({ channelId: '1', deviceId: 'door' })
  assert.match(checkDevices(draft).message, /20 位/)
  for (const [key, value] of [['refreshSeconds', 4], ['keepaliveSeconds', 86401], ['mediaIp', '256.0.0.1'],
    ['advertisedPort', 65536], ['platformId', '123'], ['domain', 'a.b#']]) {
    assert.ok(checkGateway({ ...draft, [key]: value }))
  }
})
