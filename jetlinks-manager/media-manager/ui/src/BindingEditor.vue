<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { ReloadOutlined } from '@ant-design/icons-vue'
import { sources } from './api'
import { bindingOf, validateBinding, pullModeHints, pullModeOptions, type Binding } from './model'

const props = defineProps<{ item?: Binding; parentId?: string | null; saving: boolean }>()
const emit = defineEmits<{ (e: 'save', data: Binding): void; (e: 'close'): void }>()
const draft = ref<Binding>(props.item ? bindingOf(props.item) : {
  deviceId: '', sourceId: '', parentId: props.parentId || null, channelId: null, enabled: true, version: 0, pullMode: 'onDemand',
})
const child = ref(!!draft.value.parentId)
const sourceIds = ref<string[]>([])
const options = computed(() => sourceIds.value.map(value => ({ label: value, value })))
const loading = ref(false)
const loadError = ref('')
const error = ref('')
const load = new AbortController()

async function reload() {
  if (loading.value) return
  loading.value = true
  loadError.value = ''
  try {
    sourceIds.value = await sources(load.signal)
    if (!sourceIds.value.length) loadError.value = '暂无视频源，请在站端配置 RTSP 视频源后刷新'
  } catch (e) {
    loadError.value = e instanceof Error ? e.message : '获取视频源失败'
  } finally {
    loading.value = false
  }
}

function submit() {
  if (loading.value || props.saving || loadError.value) return
  const data = bindingOf(draft.value)
  if (!props.item) data.pullMode = draft.value.pullMode
  if (!child.value) data.parentId = data.channelId = null
  error.value = validateBinding(data, child.value, sourceIds.value) || ''
  if (!error.value) emit('save', data)
}

onMounted(reload)
onBeforeUnmount(() => load.abort())
</script>

<template>
  <a-modal visible centered :title="item ? '编辑绑定' : '绑定摄像机'" :mask-closable="false"
           :body-style="{ maxHeight: 'calc(100dvh - 150px)', overflowY: 'auto' }"
           :confirm-loading="saving" :ok-button-props="{ disabled: loading || !!loadError }"
           ok-text="保存" @ok="submit" @cancel="!saving && emit('close')">
    <a-form layout="vertical" :model="draft" @finish="submit">
      <a-form-item label="接入方式">
        <a-radio-group v-model:value="child" aria-label="接入方式">
          <a-radio-button :value="false">直连摄像机</a-radio-button>
          <a-radio-button :value="true">NVR 子摄像机</a-radio-button>
        </a-radio-group>
      </a-form-item>
      <a-form-item label="摄像机设备 ID" name="deviceId" required>
        <a-input v-model:value.trim="draft.deviceId" :disabled="!!item" placeholder="输入已激活的摄像机设备 ID" />
      </a-form-item>
      <template v-if="child">
        <a-form-item label="NVR 设备 ID" name="parentId" required>
          <a-input v-model:value.trim="draft.parentId" placeholder="输入上级设备 ID" />
        </a-form-item>
        <a-form-item label="通道 ID" name="channelId" required>
          <a-input v-model:value.trim="draft.channelId" placeholder="输入录像机通道 ID" />
        </a-form-item>
      </template>
      <a-form-item label="RTSP 视频源" name="sourceId" required>
        <div class="source-field">
          <a-select :value="draft.sourceId || undefined" :loading="loading" :options="options"
                    show-search option-filter-prop="label" placeholder="选择站端预置的视频源别名"
                    @update:value="draft.sourceId = $event" />
          <a-button title="刷新视频源" aria-label="刷新视频源" :loading="loading" @click="reload">
            <template #icon><ReloadOutlined /></template>
          </a-button>
        </div>
      </a-form-item>
      <a-form-item v-if="!item" label="拉流策略" :extra="pullModeHints[draft.pullMode || 'onDemand']">
        <a-radio-group v-model:value="draft.pullMode" aria-label="拉流策略">
          <a-radio-button v-for="mode in pullModeOptions" :key="mode.value" :value="mode.value">{{ mode.label }}</a-radio-button>
        </a-radio-group>
      </a-form-item>
      <a-form-item label="启用通道" name="enabled">
        <a-switch v-model:checked="draft.enabled" aria-label="启用通道" />
      </a-form-item>
    </a-form>
    <a-alert v-if="loadError || error" type="error" show-icon :message="loadError || error" />
  </a-modal>
</template>

<style scoped>
.source-field { display: grid; grid-template-columns: minmax(0, 1fr) auto; gap: 8px; }
</style>
