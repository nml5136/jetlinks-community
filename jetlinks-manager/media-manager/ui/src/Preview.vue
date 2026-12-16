<script setup lang="ts">
import { onBeforeUnmount, ref, watch } from 'vue'
import { CameraOutlined, ReloadOutlined } from '@ant-design/icons-vue'
import { play } from './player'
import type { Camera } from './model'

const props = defineProps<{ item: Camera; downloading: boolean; canSnapshot: boolean }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'snapshot'): void }>()
const video = ref<HTMLVideoElement>()
const error = ref('')
const waiting = ref(true)
let controller: AbortController | undefined
let timer: number

function stop() {
  clearTimeout(timer)
  controller?.abort()
}

function fail(reason: string) {
  if (controller?.signal.aborted) return
  stop()
  error.value = reason
  waiting.value = false
}

function buffering() {
  clearTimeout(timer)
  waiting.value = true
  timer = window.setTimeout(() => fail('视频加载超时，请检查网络后重试'), 20000)
}

function playing() {
  clearTimeout(timer)
  waiting.value = false
}

function start() {
  stop()
  if (!video.value) return
  error.value = ''
  buffering()
  controller = new AbortController()
  const { signal } = controller
  play(video.value, props.item.deviceId, signal).catch(e => {
    if (!signal.aborted) fail(e instanceof Error ? e.message : '无法播放视频')
  })
}

watch(video, start, { flush: 'post' })
onBeforeUnmount(stop)
</script>

<template>
  <a-modal visible centered width="min(960px, 94vw)" :title="'实时预览 · ' + item.deviceId" @cancel="emit('close')">
    <div class="screen">
      <video ref="video" muted autoplay playsinline controls :aria-label="item.deviceId + ' 实时画面'"
             @playing="playing" @waiting="buffering" @error="fail('视频解码失败，请检查 H.264 编码')" />
      <a-spin v-if="waiting" class="waiting" tip="正在连接视频源" />
    </div>
    <a-alert v-if="error" show-icon type="error" :message="error" />
    <template #footer>
      <a-button v-if="error" @click="start"><template #icon><ReloadOutlined /></template>重试</a-button>
      <a-button v-if="canSnapshot" :loading="downloading" @click="emit('snapshot')"><template #icon><CameraOutlined /></template>下载截图</a-button>
      <a-button type="primary" @click="emit('close')">关闭</a-button>
    </template>
  </a-modal>
</template>

<style scoped>
.screen { position: relative; background: #0d1420; }
video { display: block; width: 100%; aspect-ratio: 16/9; max-height: 62dvh; }
.waiting { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); color: white; }
</style>
