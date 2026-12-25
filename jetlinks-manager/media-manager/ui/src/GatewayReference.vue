<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue'
import { searchCandidate, type Lookup } from './api'

const props = defineProps<{ kind: Lookup; value?: string; query: boolean; label: string }>()
const emit = defineEmits<{ (e: 'update:value', value: string): void }>()
const items = ref<{ label: string; value: string }[]>([])
const unavailable = ref(false)
let timer: number
let pending: AbortController | undefined

function cancel() {
  window.clearTimeout(timer)
  pending?.abort()
  items.value = []
}

function search(text: string) {
  cancel()
  unavailable.value = false
  if (!text.trim() || !props.query) return
  timer = window.setTimeout(async () => {
    pending = new AbortController()
    const { signal } = pending
    try {
      const data = await searchCandidate(props.kind, text, signal)
      if (!signal.aborted) items.value = data
    } catch {
      if (!signal.aborted) unavailable.value = true
    }
  }, 300)
}

watch(() => props.kind, cancel)
onBeforeUnmount(cancel)
</script>

<template>
  <div class="reference">
    <a-auto-complete v-if="query" :value="value" :options="items" :aria-label="label"
                   :filter-option="false" :placeholder="kind === 'childrenDevice' ? '搜索或填写子设备 ID' : '输入名称搜索或直接填写 ID'"
                   @update:value="emit('update:value', $event)" @search="search" />
    <a-input v-else :value="value" :placeholder="'请输入' + label" :aria-label="label" @update:value="emit('update:value', $event)" />
    <small v-if="unavailable">搜索暂不可用，可直接填写 ID</small>
  </div>
</template>

<style scoped>
.reference { min-width: 0; }
.reference .ant-select { width: 100%; }
</style>
