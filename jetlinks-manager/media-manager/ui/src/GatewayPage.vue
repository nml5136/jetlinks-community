<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref } from 'vue'
import zhCN from 'ant-design-vue/es/locale/zh_CN'
import { gatewayConfig, permissions, saveGateway } from './api'
import GatewayEditor from './GatewayEditor.vue'
import type { GatewayConfig } from './gatewayConfig'

const props = defineProps<{ provider: GatewayConfig['provider']; id?: string; enabled: boolean }>()
const editor = ref<InstanceType<typeof GatewayEditor>>()
const source = ref<GatewayConfig>()
const rights = ref<Awaited<ReturnType<typeof permissions>>>()
const has = (actions: Set<string>, action: string) => actions.has(action) || actions.has('*')
const lifecycle = new AbortController()
const { signal } = lifecycle
const error = ref('')
const saving = ref(false)
const loading = ref(false)

async function load() {
  loading.value = true
  error.value = ''
  try {
    if (props.provider !== 'gb28181-2016' && props.provider !== 'onvif') throw new Error('请选择国标或 ONVIF 网关')
    const access = await permissions(signal)
    if (!has(access.gateways, 'save')) throw new Error('没有保存设备接入网关的权限')
    if (props.id) {
      const config = await gatewayConfig(props.id, signal)
      if (config.id !== props.id || config.provider !== props.provider) throw new Error('网关信息已变更，请重新打开')
      source.value = config
    }
    if (!signal.aborted) rights.value = access
  } catch (e) {
    if (!signal.aborted) error.value = e instanceof Error ? e.message : '网关加载失败'
  } finally {
    loading.value = false
  }
}

async function save(config: GatewayConfig) {
  if (saving.value || !rights.value || signal.aborted) return
  saving.value = true
  error.value = ''
  try {
    const { id, name, provider } = await saveGateway(config, !props.id, signal)
    // Only return the gateway identity to the native selector, never the profile or credentials.
    if (!signal.aborted) window.parent.postMessage({ type: 'jetlinks:gateway-saved', id, name, provider }, location.origin)
  } catch (e) {
    if (!signal.aborted) error.value = e instanceof Error ? e.message : '保存网关失败'
    saving.value = false
  }
}

onMounted(load)
onBeforeUnmount(() => lifecycle.abort())
</script>

<template>
  <a-config-provider :locale="zhCN">
    <main id="station-gateway">
      <a-spin v-if="loading" />
      <GatewayEditor v-if="rights" ref="editor" :source="source" :provider="provider" :add-device="false"
                     :query-devices="has(rights.instances, 'query')" :query-products="has(rights.products, 'query')"
                     :saving="saving" @submit="save" @error="error = $event" />
      <a-alert v-if="error" type="error" show-icon :message="error" />
      <footer v-if="rights">
        <a-popconfirm v-if="id && enabled" title="保存后将重载已启用的网关，可能短暂中断视频接入。确认保存？"
                      @confirm="editor?.submit()">
          <a-button type="primary" :loading="saving">保存并重载</a-button>
        </a-popconfirm>
        <a-button v-else type="primary" :loading="saving" @click="editor?.submit()">保存网关</a-button>
      </footer>
      <a-button v-else-if="!loading" type="link" @click="load">重新加载</a-button>
    </main>
  </a-config-provider>
</template>

<style scoped>
main { max-width: 920px; padding: 4px; }
footer { margin-top: 16px; }
</style>
