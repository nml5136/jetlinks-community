<script setup lang="ts">
import { computed, ref } from 'vue'
import DriverFields from './DriverFields.vue'
import { activeFields, checkFields, defaults, type Driver } from './drivers'
import { createId, validInterval, type Channel, type Collector } from './model'

const props = defineProps<{
  providers: Driver[]
  kind: 'channel' | 'collector'
  channel?: Channel
  collector?: Collector
  adding: boolean
  saving: boolean
}>()
const emit = defineEmits<{
  (e: 'save', channel: Channel, collectorId?: string): void
  (e: 'close'): void
}>()
const isChannel = props.kind === 'channel'
const choices = props.providers.map(d => ({ label: d.name, value: d.id }))
const first = props.providers[0]
const channel = ref<Channel>(isChannel && props.adding ? {
  id: createId(), name: '', provider: first.id, ...defaults(first.channel), requestTimeout: 2000,
  enabled: false, version: 0, collectors: [],
} : { ...props.channel! })
const driver = computed(() => props.providers.find(d => d.id === channel.value.provider)!)
const collector = ref<Collector>(props.adding || !props.collector ? {
  id: createId(), name: '', ...defaults(driver.value.collector), interval: 3000, points: [],
} : { ...props.collector })
const error = ref('')

function switchDriver(id: string) {
  const next = props.providers.find(d => d.id === id)
  if (!props.adding || !next) return
  const { name, requestTimeout } = channel.value
  channel.value = { id: channel.value.id, name, provider: id, requestTimeout, enabled: false, version: 0,
    collectors: [], ...defaults(next.channel) }
  error.value = ''
}

function submit() {
  const c = activeFields(driver.value.channel, channel.value)
  const u = activeFields(driver.value.collector, collector.value)
  error.value = (isChannel ? checkFields(driver.value.channel, c) : checkFields(driver.value.collector, u)) ?? ''
  if (error.value) return
  if (isChannel) {
    c.name = c.name.trim()
    if (!c.name || !Number.isInteger(c.requestTimeout) || c.requestTimeout < 1 || c.requestTimeout > 60000) {
      error.value = '请填写完整的通道参数'
      return
    }
    emit('save', c)
  } else {
    u.name = u.name.trim()
    u.deviceId = u.deviceId?.trim() || undefined
    if (!u.name || !validInterval(u.interval)) {
      error.value = '请填写名称和周期，周期为 0 或 100 到 86400000 毫秒'
      return
    }
    const collectors = props.adding ? [...c.collectors, u] : c.collectors.map(i => i.id === u.id ? u : i)
    emit('save', { ...c, collectors }, u.id)
  }
}
</script>

<template>
  <a-modal centered :body-style="{ maxHeight: 'calc(100dvh - 150px)', overflowY: 'auto' }"
           visible :title="(adding ? '新增' : '编辑') + (isChannel ? '通道' : '采集器')"
           ok-text="保存" :confirm-loading="saving" :mask-closable="false"
           @ok="submit" @cancel="!saving && emit('close')">
    <a-form layout="vertical" class="fields" :model="isChannel ? channel : collector">
      <template v-if="isChannel">
        <a-form-item class="full" label="协议驱动" name="provider" required>
          <a-select :value="channel.provider" :disabled="!adding" :options="choices" @change="switchDriver" />
        </a-form-item>
        <a-form-item class="full" label="通道名称" name="name" required><a-input v-model:value.trim="channel.name" placeholder="请输入通道名称" /></a-form-item>
        <DriverFields :key="driver.id" :fields="driver.channel" :draft="channel" />
        <a-form-item label="请求超时 (ms)" name="requestTimeout" required><a-input-number v-model:value="channel.requestTimeout" :min="1" :max="60000" :precision="0" /></a-form-item>
      </template>
      <template v-else>
        <a-form-item class="full" label="采集器名称" name="name" required><a-input v-model:value.trim="collector.name" placeholder="请输入采集器名称" /></a-form-item>
        <DriverFields :fields="driver.collector" :draft="collector" />
        <a-form-item label="默认周期 (ms)" name="interval" required extra="填 0 仅手动试读"><a-input-number v-model:value="collector.interval" :min="0" :max="86400000" :precision="0" /></a-form-item>
        <a-form-item class="full" label="设备 ID" name="deviceId" extra="映射物模型属性前需绑定已激活设备">
          <a-input v-model:value.trim="collector.deviceId" :maxlength="64" placeholder="请输入设备 ID" allow-clear />
        </a-form-item>
      </template>
    </a-form>
    <a-alert v-if="error" type="error" show-icon :message="error" />
  </a-modal>
</template>
