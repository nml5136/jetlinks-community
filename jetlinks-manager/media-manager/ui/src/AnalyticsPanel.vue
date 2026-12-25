<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { PlayCircleOutlined, StopOutlined, UndoOutlined, DeleteOutlined } from '@ant-design/icons-vue'
import { json } from './api'
import { play, playMjpeg } from './player'
import { message } from 'ant-design-vue'
import type { Input } from './workbench'
import { canRequestStream, stateOf, states, type Camera } from './model'
import {
  algorithms, initial, area, position, rectangle, phaseNames, readingText,
  type Algorithm, type Config, type Result,
} from './analytics'

const props = defineProps<{ item: Camera; cameras: Camera[]; canSave: boolean; input?: Input; canEdit?: boolean; disabledIds?: string[] }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'select', item: Camera): void }>()
const video = ref<HTMLVideoElement>()
const canvas = ref<HTMLCanvasElement>()
let inputPath = props.input ? '/video-ai/inputs/' + props.input.ref : ''
const rtsp = props.input?.kind === 'rtsp'
const bound = !props.input || props.input.kind === 'device'
const linkReady = ref(!bound)
const linkError = ref('')
const preset = ref('')
let autoStart = !!props.input?.start
let renew: number
const ready = ref(false)
const streamError = ref('')
const error = ref('')
const busy = ref(false)
const trial = ref('')
const plan = ref<Result>()
const result = ref<Result>()
const config = ref<Config>(props.input?.config || initial('v01-zone-intrusion'))
const aspect = ref(config.value.aspect)
const lifetime = new AbortController()
const endpoint = '/media/analytics/' + encodeURIComponent(props.item.deviceId)
const streamAvailable = computed(() => canRequestStream(props.item))
const locked = computed(() => !!trial.value || busy.value || !!plan.value)
const version = props.item.version
const changed = computed(() => !!plan.value && plan.value.version !== version)
const algorithm = computed(() => config.value.algorithm)
const points = computed(() => config.value.points)
const analog = computed(() => algorithm.value === 'read-analog')
const meter = computed(() => algorithm.value.startsWith('read-'))
const line = computed(() => algorithm.value.startsWith('v02') || algorithm.value.startsWith('v03'))
const whole = computed(() => algorithm.value === 'v08-video-health')
const region = computed(() => !line.value && !meter.value && !whole.value)
const complete = computed(() => whole.value || points.value.length >= (analog.value ? 5 : region.value ? 3 : 2))
const tips = computed(() => {
  if (whole.value) return '诊断整幅画面的遮挡、模糊、冻结及亮度。'
  if (analog.value) return ['框选表盘 · 点击第一角', '点击对角，框住完整表盘', '点击指针转轴中心',
    '点击最小量程刻度', '点击最大量程刻度'][points.value.length] || '标定完成，请核对量程和旋转方向。仅适用于线性表盘。'
  if (meter.value) return '点击两个对角，仅框住一个显示值，避免包含相邻数字。'
  if (line.value) return '点击两个端点画线，双向检测。'
  return '依次点击画面标记顶点，至少 3 点自动闭合。以人员脚底中心判定。'
})
const reading = computed(() => result.value?.events?.find(event =>
  event.phase === 'reading' && result.value?.frame?.frameId === event.frameId))
const precision = computed(() => {
  if (!meter.value || points.value.length < 2) return []
  const bounds = rectangle(points.value)
  return [bounds.x, bounds.y, bounds.x + bounds.width, bounds.y + bounds.height]
})
function adjust(index: number, value: number | null) {
  if (value == null || !Number.isFinite(value)) return
  const edges = [...precision.value]
  edges[index] = value / 100
  if (edges[0] >= edges[2] || edges[1] >= edges[3]) return
  config.value.points = [[edges[0], edges[1]], [edges[2], edges[3]], ...points.value.slice(2)]
}
// COCO also reports vehicles. Only persons above the selected threshold take part in these rules.
const boxes = computed(() => (result.value?.frame?.detections || [])
  .filter(box => box.cls === 'person' && box.score >= config.value.score))
const tags = computed(() => {
  const labels: { left: number; top: number; score: number }[] = []
  for (const { bboxNorm, score } of boxes.value) {
    const left = Math.min(.93, Math.max(.07, (bboxNorm[0] + bboxNorm[2]) / 2))
    let top = Math.max(.06, bboxNorm[1])
    while (top >= .055 && labels.some(l => Math.abs(l.left - left) < .085 && Math.abs(l.top - top) < .052)) {
      top -= .055
    }
    if (top >= .055) labels.push({ left, top, score })
  }
  return labels
})
const stateNames: Record<string, string> = { RUNNING: '分析中', FAILED: '分析失败', STOPPED: '已停止', STARTING: '启动中', ACCEPTED: '已受理', WAITING: '等待中' }
const fresh = computed(() => streamAvailable.value && !!result.value?.frame?.provider && result.value?.status === 'RUNNING')
const canStart = computed(() => !locked.value && ready.value && streamAvailable.value && complete.value)
let player: AbortController | undefined
let timer: number
let generation = 0

function selectCamera(id: string) {
  const item = props.cameras.find(row => row.deviceId === id)
  if (item) emit('select', item)
}
function draw(event: MouseEvent) {
  if (locked.value || !ready.value || whole.value || points.value.length >= (analog.value ? 5 : region.value ? 32 : 2)) return
  points.value.push(position(event.clientX, event.clientY, (event.currentTarget as HTMLElement).getBoundingClientRect()))
}
function videoSize() {
  const width = rtsp ? canvas.value?.width : video.value?.videoWidth
  const height = rtsp ? canvas.value?.height : video.value?.videoHeight
  if (!width || !height) return
  const ratio = width / height
  if (Math.abs(aspect.value - ratio) > .02 && !locked.value && points.value.length) {
    config.value.points = []
    message.warning('视频比例已变化，请重新划区或标定')
  }
  aspect.value = ratio
  ready.value = true
  if (autoStart && canStart.value) {
    autoStart = false
    void action('trial')
  }
}
async function savePreset() {
  try {
    config.value.aspect = aspect.value
    await json('/video-ai/presets/' + encodeURIComponent(preset.value.trim()), lifetime.signal, 'PUT', config.value)
    message.success('已保存配置 ' + preset.value)
    preset.value = ''
  } catch (e) { error.value = (e as Error).message }
}
function preview() {
  player?.abort()
  ready.value = false
  streamError.value = ''
  if (!streamAvailable.value || !video.value) return
  player = new AbortController()
  const signal = player.signal
  // Bound cameras must use the same authorised native/audio/H.264 fallback as the ordinary preview.
  // The inference worker still reads the original stream at the source resolution.
  const stream = !bound && inputPath ? inputPath + '/live.mp4' : undefined
  const running = rtsp && canvas.value && stream ? playMjpeg(canvas.value, stream, signal, videoSize)
    : play(video.value, props.item.deviceId, signal, stream)
  running.catch(e => {
    if (!signal.aborted) {
      ready.value = false
      streamError.value = e.message
    }
  })
}
const url = (path: string, rev = version) => (inputPath && path.startsWith('/trials') ? inputPath : endpoint) + path + '?version=' + rev
const request = (path: string, method = 'GET', data?: Config, rev = version) =>
  json<Result>(url(path, rev), lifetime.signal, method, data)
function resetPolling() {
  generation++
  clearTimeout(timer)
  result.value = undefined
}

async function refresh() {
  const epoch = generation
  if (inputPath && !trial.value && !bound) return
  try {
    const response = trial.value ? await request('/trials/' + trial.value + '/poll', 'POST') : await request('/plan')
    if (lifetime.signal.aborted || generation !== epoch) return
    if (!trial.value) {
      linkReady.value = true
      linkError.value = ''
      if (response.enabled && response.id !== plan.value?.id && response.version === version) config.value = response.config
      plan.value = response.enabled ? response : undefined
    }
    result.value = trial.value || (plan.value && !changed.value) ? response : undefined
    error.value = ''
  } catch (e) {
    if (lifetime.signal.aborted || generation !== epoch) return
    if (bound && !trial.value && !plan.value) {
      linkReady.value = false
      linkError.value = '正式联动暂不可用，仍可拉流测试。' + (e as Error).message
      return
    }
    error.value = (e as Error).message
    result.value = undefined
    return
  }
  if (plan.value || trial.value) timer = window.setTimeout(refresh, trial.value ? 500 : 1000)
}

async function action(op: 'trial' | 'publish' | 'stop' | 'disable') {
  if (busy.value) return
  busy.value = true
  resetPolling()
  error.value = ''
  try {
    if (op === 'stop') {
      await request('/trials/' + trial.value, 'DELETE')
      trial.value = ''
    } else if (op === 'disable' && plan.value) {
      await request('/plan/' + plan.value.id, 'DELETE', undefined, plan.value.version)
      plan.value = undefined
    } else {
      if (op === 'trial' && !inputPath) {
        // The original video-access dialog has no preallocated workbench lease.
        const source = { kind: 'device', deviceId: props.item.deviceId, version }
        const data = await json<{ ref: string }>('/video-ai/inputs', lifetime.signal, 'POST', source)
        lifetime.signal.throwIfAborted()
        inputPath = '/video-ai/inputs/' + data.ref
        renewInput()
      }
      config.value.aspect = aspect.value
      const response = await request(op === 'trial' ? '/trials' : '/plan', 'POST', config.value)
      if (op === 'trial') trial.value = response.id
      else plan.value = { ...response, enabled: true, version, config: config.value }
    }
    await refresh()
  } catch (e) {
    if (!lifetime.signal.aborted) error.value = (e as Error).message
  } finally {
    busy.value = false
  }
}

function renewInput() {
  clearInterval(renew)
  renew = window.setInterval(async () => {
    try {
      await json(inputPath + '/renew', lifetime.signal, 'POST')
    } catch (e) {
      if (lifetime.signal.aborted) return
      clearInterval(renew)
      player?.abort()
      resetPolling()
      ready.value = false
      streamError.value = (e as Error).message
    }
  }, 10000)
}

onMounted(() => {
  preview()
  void refresh()
  if (inputPath) renewInput()
})
watch(streamAvailable, preview)
onBeforeUnmount(() => {
  resetPolling()
  player?.abort()
  lifetime.abort()
  clearInterval(renew)
  if (inputPath) {
    void json(inputPath, new AbortController().signal, 'DELETE').catch(() => {})
  }
})
</script>

<template>
  <a-modal visible centered width="min(1200px, 96vw)" title="AI 视频分析" :mask-closable="false" @cancel="emit('close')">
    <div class="ai-grid">
      <div class="monitor">
        <div class="ai-bar">
          <strong v-if="input">{{ item.deviceId }}</strong>
          <a-select v-else aria-label="选择摄像机" show-search :value="item.deviceId" :disabled="busy"
                    :options="cameras.map(c => ({ value: c.deviceId, label: c.deviceId + (c.channelId ? ' · ' + c.channelId : '') }))"
                    @change="selectCamera" />
          <a-badge :status="ready ? 'success' : 'default'" :text="ready ? '实时画面' : states[stateOf(item)].label" />
        </div>
        <div class="viewport">
          <div class="surface" :style="{ aspectRatio: aspect, maxWidth: (aspect * 51) + 'vh' }" @click="draw">
            <canvas v-if="rtsp" ref="canvas" />
            <video v-show="!rtsp" ref="video" autoplay muted playsinline @playing="videoSize" @resize="videoSize" />
            <svg viewBox="0 0 1 1" preserveAspectRatio="none" aria-label="分析区域">
              <g class="drawing">
                <polygon v-if="region && points.length > 2" :points="points.map(p => p.join(',')).join(' ')" />
                <polyline v-else-if="!meter" :points="points.map(p => p.join(',')).join(' ')" fill="none" />
                <rect v-if="meter && points.length >= 2" v-bind="rectangle(points)" />
                <line v-for="(p, i) in points.slice(3)" v-show="analog" :key="i"
                      :x1="points[2][0]" :y1="points[2][1]" :x2="p[0]" :y2="p[1]" />
              </g>
              <g v-if="fresh" class="boxes">
                <rect v-for="(box, i) in boxes" :key="i" :x="box.bboxNorm[0]" :y="box.bboxNorm[1]"
                      :width="box.bboxNorm[2] - box.bboxNorm[0]" :height="box.bboxNorm[3] - box.bboxNorm[1]" />
              </g>
            </svg>
            <i v-for="(p, i) in points" :key="i" :style="{ left: p[0] * 100 + '%', top: p[1] * 100 + '%' }">
              {{ analog && i >= 2 ? ['心', '低', '高'][i - 2] : i + 1 }}
            </i>
            <template v-if="fresh">
              <span v-for="(tag, i) in tags" :key="i" class="tag"
                    :style="{ left: tag.left * 100 + '%', top: tag.top * 100 + '%' }">
                {{ Math.round(tag.score * 100) }}%
              </span>
            </template>
            <div v-if="!ready" class="placeholder">{{ streamError || (streamAvailable ? '正在连接视频流…' : '请检查摄像机绑定与拉流状态') }}</div>
          </div>
        </div>
        <div class="ai-bar draw-tools">
          <span>{{ tips }}</span>
          <a-button v-if="!ready" size="small" @click="preview">重连</a-button>
          <template v-if="!locked && !whole">
            <a-button v-if="region" size="small" @click="config.points = area()">全画面</a-button>
            <a-button size="small" :disabled="!points.length" @click="points.pop()"><UndoOutlined />撤销</a-button>
            <a-button size="small" :disabled="!points.length" @click="config.points = []"><DeleteOutlined />清空</a-button>
          </template>
        </div>
        <details v-if="meter && precision.length" class="precision">
          <summary>微调识别框（占画面宽高的百分比）</summary>
          <div>
            <label v-for="(value, i) in precision" :key="i">{{ ['左边界', '上边界', '右边界', '下边界'][i] }}
              <a-input-number :value="Number((value * 100).toFixed(3))" :step=".1" :min="0" :max="100"
                              :disabled="locked" @change="(v: number) => adjust(i, v)" />
            </label>
          </div>
        </details>
        <div v-if="result" class="output">
          <div class="ai-bar">
            <strong>{{ stateNames[result.status] || result.status }}</strong>
            <span>已分析 {{ result.stats?.framesProcessed || 0 }} 帧</span>
            <span>{{ result.stats?.actualFps || '—' }} FPS</span>
            <span v-if="result.stats?.inferLatencyMsAvg">推理 {{ result.stats.inferLatencyMsAvg }} ms</span>
            <span>{{ result.frame?.provider?.replace('ExecutionProvider', '') }}</span>
            <span v-if="fresh && !meter && !whole">画面人员 {{ boxes.length }}</span>
            <span v-if="fresh && !meter">事件 {{ result.stats?.eventsEmitted || 0 }}</span>
          </div>
          <div v-if="meter" class="reading">{{ config.pointId }}　{{ fresh ? readingText(reading) : '等待新帧' }}</div>
          <div v-if="fresh && reading?.rawText" class="hint">识别原文　{{ reading.rawText }}</div>
          <div v-if="fresh && reading?.angle != null" class="hint">指针角度　{{ reading.angle }}°</div>
          <div v-if="result.pending" class="hint">有 {{ result.pending }} 条设备消息待确认</div>
          <div v-if="!fresh" class="hint">{{ result.stats?.lastReadingError || '暂无新鲜结果，请检查拉流状态及算法服务。' }}</div>
          <div v-for="fact in result.events?.slice(0, 3)" :key="fact.eventId" class="fact">
            {{ new Date(fact.occurredAt).toLocaleTimeString('zh-CN') }}　{{ phaseNames[fact.phase] || fact.phase }}
            {{ fact.phase === 'reading' ? readingText(fact) : fact.pointId }}　{{ fact.quality }}
            <span v-if="fact.activeCount != null">区域内未恢复目标 {{ fact.activeCount }}</span>
          </div>
        </div>
      </div>

      <section class="settings">
        <h3>分析配置</h3>
        <label>业务算法
          <a-select aria-label="业务算法" :value="algorithm" :disabled="locked"
                    :options="Object.entries(algorithms).map(([value, label]) => ({ value, label, disabled: disabledIds?.includes(value) }))"
                    @change="(id: Algorithm) => config = initial(id)" />
        </label>
        <template v-if="!meter && !whole">
          <label>最低置信度<a-input-number v-model:value="config.score" :min=".05" :max="1" :step=".05" :disabled="locked" /></label>
          <label v-if="region">{{ algorithm === 'v06-duty-absence' ? '离岗' : '持续' }}时长（毫秒）
            <a-input-number v-model:value="config.duration" :step="200" :min="200" :max="3600000" :disabled="locked" />
          </label>
          <label v-if="algorithm === 'v04-crowd-density'">人数阈值<a-input-number v-model:value="config.count" :min="1" :disabled="locked" /></label>
        </template>
        <template v-if="meter">
          <div class="pair">
            <label>仪表位号<a-input v-model:value="config.pointId" :disabled="locked" /></label>
            <label>单位<a-input v-model:value="config.unit" :disabled="locked" /></label>
          </div>
          <template v-if="analog">
            <div class="pair">
              <label>最小量程<a-input-number v-model:value="config.minimum" :disabled="locked" /></label>
              <label>最大量程<a-input-number v-model:value="config.maximum" :disabled="locked" /></label>
            </div>
            <a-radio-group v-model:value="config.clockwise" :disabled="locked">
              <a-radio :value="true">顺时针</a-radio><a-radio :value="false">逆时针</a-radio>
            </a-radio-group>
          </template>
          <label v-else>小数位数<a-input-number v-model:value="config.decimals" :min="0" :max="6" placeholder="自动" :disabled="locked" /></label>
          <div class="pair">
            <label>告警下限<a-input-number v-model:value="config.low" placeholder="可选" :disabled="locked" /></label>
            <label>告警上限<a-input-number v-model:value="config.high" placeholder="可选" :disabled="locked" /></label>
          </div>
          <div class="hint">仅 GOOD 质量的读数可更新设备数值。相机位置或变焦变化后需重新标定。</div>
        </template>
        <a-alert v-if="changed" type="warning" message="绑定已变更，原联动已暂停。请先停用旧任务，再重新画区。" />
        <a-alert v-else-if="plan" :type="fresh ? 'success' : 'warning'" :message="fresh ? '已启用后台联动，关闭窗口后继续分析。修改前请停用。' : '已保存后台联动，等待有效结果。'" />
        <a-alert v-else type="info" message="试运行仅供调试。不会上报设备消息或触发平台告警，关闭或切换摄像机后结束。" />
        <div v-if="canEdit && !plan" class="ai-bar">
          <a-input v-model:value="preset" placeholder="配置名称，最多 48 字" :maxlength="48" style="flex: 1; min-width: 100px" />
          <a-button :disabled="!complete || !preset.trim() || !ready" @click="savePreset">保存配置</a-button>
        </div>
        <a-alert v-if="linkError" type="warning" :message="linkError" />
        <div v-else-if="bound" class="hint">正式联动需先合并 AI 分析物模型，并在规则引擎配置 aiVideoEvent 事件的触发与解除条件。</div>
      </section>
    </div>
    <a-alert v-if="error" show-icon type="error" :message="error">
      <template #action><a-button size="small" @click="resetPolling(); refresh()">重试</a-button></template>
    </a-alert>
    <template #footer>
      <a-button @click="emit('close')">关闭</a-button>
      <a-popconfirm v-if="canSave && plan" title="停用后台分析？已触发的告警请在告警管理中核实处置。" @confirm="action('disable')">
        <a-button danger :loading="busy">停用联动</a-button>
      </a-popconfirm>
      <a-popconfirm v-else-if="canSave && linkReady && !trial" title="持续分析并向设备上报结果？已配置的规则可能触发正式告警。" @confirm="action('publish')">
        <a-button :disabled="!canStart" :loading="busy">启用联动</a-button>
      </a-popconfirm>
      <a-button v-if="trial" aria-label="停止测试" :loading="busy" danger @click="action('stop')"><StopOutlined />停止测试</a-button>
      <a-button v-else-if="!plan" aria-label="开始测试" type="primary" :disabled="!canStart" :loading="busy" @click="action('trial')">
        <PlayCircleOutlined />开始测试
      </a-button>
    </template>
  </a-modal>
</template>

<style scoped>
.ai-grid { display: grid; grid-template-columns: minmax(0, 1fr) minmax(270px, 29%); gap: 24px; }
.ai-bar { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; }
.ai-bar :deep(.ant-select) { flex: 1; min-width: 130px; }
.monitor { min-width: 0; }
.viewport { margin: 12px 0; background: #0c1421; border-radius: 6px; display: grid; place-items: center; overflow: hidden; }
.surface { position: relative; width: 100%; user-select: none; cursor: crosshair; }
.surface video, .surface canvas, .surface svg, .placeholder { position: absolute; inset: 0; width: 100%; height: 100%; }
.placeholder { display: grid; place-items: center; color: #ced9e9; background: #101f32; }
.drawing > *, .boxes rect { stroke: #42d8ff; stroke-width: 2; vector-effect: non-scaling-stroke; }
.drawing rect, .drawing polygon { fill: #00baff20; }
.boxes rect { stroke: #5ef896; fill: none; }
.surface i, .tag { position: absolute; pointer-events: none; font: 12px/18px sans-serif; text-align: center; }
.surface i { transform: translate(-50%, -50%); border-radius: 50%; width: 18px; color: white; background: #1168d2; }
.tag { white-space: nowrap; transform: translate(-50%, -100%); padding: 0 3px; background: #5ef896; color: #072717; }
.precision { margin-top: 10px; font-size: 13px; color: #42516a; }
.precision summary { cursor: pointer; }
.precision > div { display: grid; grid-template-columns: repeat(auto-fit, minmax(100px, 1fr)); gap: 8px; }
.precision :deep(.ant-input-number) { width: 100%; }
.draw-tools > span { flex: 1; min-width: 160px; }
.draw-tools, .hint, .fact { font-size: 13px; color: #627187; }
.settings { display: flex; flex-direction: column; gap: 14px; padding: 16px; border: 1px solid #e4e9f0; border-radius: 6px; }
.settings h3 { font-size: 15px; font-weight: 600; margin: 0; }
.settings label { display: grid; gap: 5px; min-width: 0; }
.settings :deep(.ant-input-number), .settings :deep(.ant-select) { width: 100%; }
.settings :deep(.ant-radio-wrapper) { display: inline-flex; }
.pair { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
.output { background: #f4f8fc; padding: 12px 16px; margin-top: 14px; border-radius: 6px; font-variant-numeric: tabular-nums; }
.output strong { color: #135ebb; }
.reading { font-size: 19px; font-weight: 600; margin-top: 6px; }
.fact { margin-top: 4px; }
@media (max-width: 810px) { .ai-grid { grid-template-columns: 1fr; } }
</style>
