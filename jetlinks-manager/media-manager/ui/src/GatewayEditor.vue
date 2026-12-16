<script setup lang="ts">
import { computed, ref } from 'vue'
import { PlusOutlined } from '@ant-design/icons-vue'
import {
  addAddress, changedServer, checkDevices, checkGateway, credentialChanged, deviceDraft,
  gatewayDraft, gatewayPayload, type GatewayConfig,
} from './gatewayConfig'
import { protocolNames } from './model'
import GatewayReference from './GatewayReference.vue'

const props = defineProps<{
  source?: GatewayConfig
  provider?: GatewayConfig['provider']
  address?: string
  addDevice: boolean
  queryDevices: boolean
  queryProducts: boolean
  saving: boolean
}>()
const emit = defineEmits<{ (e: 'submit', config: GatewayConfig): void; (e: 'error', value: string): void }>()
const draft = ref(gatewayDraft(props.source))
if (!props.source && props.provider) draft.value.provider = props.provider
const section = ref<'settings' | 'devices'>(props.addDevice ? 'devices' : 'settings')
const gb = computed(() => draft.value.provider === 'gb28181-2016')
const index = ref(0)
const item = computed(() => draft.value.devices[index.value])
const options = computed(() => draft.value.devices.map((device, value) => ({
  label: (device.nvr ? 'NVR · ' : 'IPC · ') + (device.deviceId || '新设备 ' + (value + 1)), value,
})))
const mustReplacePassword = computed(() => item.value && credentialChanged(draft.value, item.value))
const mustReplaceSecret = computed(() => !draft.value.server.secretSet || changedServer(draft.value))

function add() {
  index.value = draft.value.devices.push(deviceDraft()) - 1
}
function remove() {
  draft.value.devices.splice(index.value, 1)
  index.value = Math.max(0, Math.min(index.value, draft.value.devices.length - 1))
}

if (props.address) index.value = addAddress(draft.value, props.address)
else if (props.addDevice) add()

function submit() {
  if (props.saving) return
  const problem = checkGateway(draft.value)
  if (problem) {
    section.value = 'settings'
    emit('error', problem)
    return
  }
  const invalid = checkDevices(draft.value)
  if (invalid) {
    section.value = 'devices'
    index.value = invalid.index
    emit('error', invalid.message)
    return
  }
  emit('submit', gatewayPayload(draft.value, !props.source))
}
defineExpose({ submit })
</script>

<template>
  <section class="editor" :inert="saving ? '' : undefined">
    <a-radio-group v-model:value="section" aria-label="配置分区" button-style="solid">
      <a-radio-button value="settings">网关参数</a-radio-button>
      <a-radio-button value="devices">接入设备（{{ draft.devices.length }}）</a-radio-button>
    </a-radio-group>

    <a-form v-if="section === 'settings'" layout="vertical" :model="draft" class="fields" autocomplete="off">
      <a-form-item label="接入方式" class="full">
        <a-radio-group v-model:value="draft.provider" :disabled="!!provider || !!source || !!draft.devices.length" aria-label="接入方式">
          <a-radio-button v-for="(name, provider) in protocolNames" :key="provider" :value="provider">{{ name }}</a-radio-button>
        </a-radio-group>
        <small v-if="!source">可先保存网关，待产品关联到本网关且设备激活后，再添加接入设备。</small>
      </a-form-item>
      <a-form-item label="网关 ID" name="id" required>
        <a-input v-model:value.trim="draft.id" :disabled="!!source" :maxlength="64" placeholder="字母、数字、下划线或连字符" />
      </a-form-item>
      <a-form-item label="网关名称" name="name" required>
        <a-input v-model:value="draft.name" :maxlength="64" placeholder="请输入网关名称" />
      </a-form-item>
      <template v-if="gb">
        <a-form-item label="国标平台编号" name="platformId" required>
          <a-input v-model:value.trim="draft.platformId" placeholder="20 位数字" :maxlength="20" />
        </a-form-item>
        <a-form-item label="SIP 域" name="domain" required>
          <a-input v-model:value.trim="draft.domain" :maxlength="128" placeholder="设备注册时使用的 SIP 域" />
        </a-form-item>
        <a-form-item label="SIP 监听地址" name="bindIp" required>
          <a-input v-model:value.trim="draft.bindIp" placeholder="本站监听 IPv4" />
        </a-form-item>
        <a-form-item label="SIP 监听端口" name="port" required>
          <a-input-number v-model:value="draft.port" :precision="0" :min="1" :max="65535" />
        </a-form-item>
        <a-form-item label="SIP 对外地址" name="advertisedIp" required>
          <a-input v-model:value.trim="draft.advertisedIp" placeholder="设备可访问的信令 IPv4" />
        </a-form-item>
        <a-form-item label="SIP 对外端口" name="advertisedPort">
          <a-input-number v-model:value="draft.advertisedPort" :precision="0" :min="0" :max="65535" placeholder="留空或填 0 沿用监听端口" />
        </a-form-item>
        <a-form-item label="媒体接收地址" name="mediaIp" required>
          <a-input v-model:value.trim="draft.mediaIp" placeholder="设备可访问的 RTP 接收 IPv4" />
        </a-form-item>
        <a-form-item label="心跳超时（秒）" name="keepaliveSeconds" required>
          <a-input-number v-model:value="draft.keepaliveSeconds" :precision="0" :min="1" :max="86400" />
        </a-form-item>
      </template>
      <a-form-item v-else label="设备发现网卡" name="bindIp">
        <a-input v-model:value.trim="draft.bindIp" placeholder="手动发现时使用的本机 IPv4，可留空" />
      </a-form-item>
      <a-form-item label="目录同步间隔（秒）" name="refreshSeconds" required>
        <a-input-number v-model:value="draft.refreshSeconds" :precision="0" :min="5" :max="86400" />
      </a-form-item>
      <a-form-item label="说明" name="description" :class="{ full: !gb }">
        <a-input v-model:value="draft.description" :maxlength="255" placeholder="可选" />
      </a-form-item>
      <div class="full line">
        <label for="independent-zlm">独立媒体服务</label>
        <a-switch id="independent-zlm" v-model:checked="draft.ownServer" aria-label="独立媒体服务" />
        <small v-if="!draft.ownServer">使用站端媒体服务。未配置时仍可同步目录。</small>
      </div>
      <template v-if="draft.ownServer">
        <a-form-item label="ZLMediaKit 服务地址" required>
          <a-input v-model:value.trim="draft.server.baseUrl" aria-label="ZLMediaKit 服务地址" placeholder="http://主机地址:端口" />
        </a-form-item>
        <a-form-item label="媒体应用名" required>
          <a-input v-model:value.trim="draft.server.app" aria-label="媒体应用名" />
        </a-form-item>
        <a-form-item class="full" label="API 密钥" :required="mustReplaceSecret">
          <a-input-password v-model:value="draft.server.secret" aria-label="API 密钥" autocomplete="new-password"
                            :placeholder="mustReplaceSecret ? '输入当前媒体服务的密钥' : '已设置，留空保留原密钥'" />
        </a-form-item>
      </template>
      <a-alert v-if="!gb && changedServer(draft) && draft.devices.some(d => d.passwordSet)" class="full"
               type="warning" show-icon message="媒体服务已变更，请到接入设备中重新输入或清除 ONVIF 密码。" />
    </a-form>

    <div v-else class="devices">
      <div class="line">
        <a-select v-if="item" v-model:value="index" class="select-device" :options="options" aria-label="选择接入设备" />
        <a-button aria-label="添加设备" @click="add"><template #icon><PlusOutlined /></template>添加设备</a-button>
        <a-popconfirm v-if="item" title="从网关配置中移除此设备？平台设备会保留。" @confirm="remove">
          <a-button danger>移除设备</a-button>
        </a-popconfirm>
      </div>
      <a-empty v-if="!item" description="暂无接入设备，可先保存网关" />
      <a-form v-else :key="index" layout="vertical" :model="item" class="fields" autocomplete="off">
        <a-form-item label="设备类型">
          <a-radio-group v-model:value="item.nvr" aria-label="设备类型">
            <a-radio-button :value="false">直连摄像机</a-radio-button>
            <a-radio-button :value="true">录像机 NVR</a-radio-button>
          </a-radio-group>
        </a-form-item>
        <a-form-item label="平台设备 ID" required>
          <GatewayReference v-model:value="item.deviceId" :kind="item.nvr ? 'gateway' : 'device'"
                            :query="queryDevices" label="平台设备 ID" />
          <small>使用已激活、所属产品关联到本网关的{{ item.nvr ? '网关设备' : '直连设备' }}。</small>
        </a-form-item>
        <a-form-item v-if="gb" label="国标设备编号" name="externalId" required>
          <a-input v-model:value.trim="item.externalId" placeholder="设备注册使用的 20 位数字编号" :maxlength="20" />
        </a-form-item>
        <template v-else>
          <a-form-item class="full" label="ONVIF 设备服务地址" name="endpoint" required>
            <a-input v-model:value.trim="item.endpoint" placeholder="http://主机地址:端口/onvif/device_service" />
          </a-form-item>
          <a-form-item label="ONVIF 用户名" name="username">
            <a-input v-model:value="item.username" placeholder="匿名访问时留空" autocomplete="off" />
          </a-form-item>
        </template>
        <a-form-item label="接入密码" name="password"
                     :required="!item.clearPassword && (mustReplacePassword || gb && !item.passwordSet)">
          <a-input-password v-model:value="item.password" autocomplete="new-password" :disabled="item.clearPassword"
                            :placeholder="item.passwordSet && !mustReplacePassword ? '已设置，留空保留原密码' : gb ? '输入设备注册密码' : '匿名访问时留空'" />
          <a-form-item-rest v-if="item.passwordSet && !gb">
            <div class="line">
              <a-switch id="clear-password" v-model:checked="item.clearPassword" aria-label="清除原密码" size="small" @change="item.password = undefined" />
              <label for="clear-password">清除原密码</label>
            </div>
          </a-form-item-rest>
          <small v-if="mustReplacePassword && !item.clearPassword">认证信息已变更，请重新输入密码。</small>
        </a-form-item>

        <template v-if="item.nvr">
          <a-form-item label="子设备产品 ID" required>
            <GatewayReference v-model:value="item.childProductId" kind="child-product" :query="queryProducts" label="子设备产品 ID" />
            <small>使用已发布的网关子设备产品。</small>
          </a-form-item>
          <a-form-item label="自动创建子设备">
            <a-switch v-model:checked="item.autoCreate" aria-label="自动创建子设备" />
            <small>{{ item.autoCreate ? '同步时为未映射通道自动分配设备 ID。' : '只关联已有设备，未映射的通道将跳过。' }}</small>
          </a-form-item>
          <div class="full">
            <div class="line">
              <strong>通道映射</strong>
              <a-button aria-label="添加映射" @click="item.mappings.push({ channelId: '', deviceId: '' })">
                <template #icon><PlusOutlined /></template>添加映射
              </a-button>
            </div>
            <div v-for="(mapping, i) in item.mappings" :key="i" class="mapping">
              <a-input v-model:value.trim="mapping.channelId" aria-label="通道 ID" :placeholder="gb ? '国标通道 ID' : '视频源标识 SourceToken'" />
              <GatewayReference v-model:value="mapping.deviceId" kind="childrenDevice" :query="queryDevices" label="子设备 ID" />
              <a-button type="link" danger aria-label="删除映射" @click="item.mappings.splice(i, 1)">移除</a-button>
            </div>
          </div>
        </template>
        <a-alert v-else-if="item.mappings.length" class="full" type="warning" show-icon message="改为直连摄像机后，保存时将移除此设备的通道映射。" />
      </a-form>
    </div>
  </section>
</template>

<style scoped>
.editor { overflow-wrap: anywhere; }
.fields { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); column-gap: 20px; }
.fields, .devices { margin-top: 18px; }
.fields .ant-input-number { width: 100%; }
.fields .ant-form-item { margin-bottom: 14px; }
.full { grid-column: 1 / -1; }
.line { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.line.full { border-top: 1px solid #f0f0f0; padding-top: 14px; margin-bottom: 14px; }
.fields small { display: block; font-size: 13px; color: rgba(0, 0, 0, .58); }
.fields .line small { margin-top: 0; }
.fields small, .fields .line:not(.full) { margin-top: 6px; }
.select-device { flex: 1 1 220px; min-width: 0; }
.mapping { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)) auto; gap: 8px; margin-top: 10px; }
@media (max-width: 640px) {
  .fields .ant-form-item { display: block; min-width: 0; }
  .fields, .mapping { grid-template-columns: minmax(0, 1fr); }
  .mapping { padding-bottom: 8px; border-bottom: 1px solid #f0f0f0; }
  .mapping button { justify-self: end; }
}
</style>
