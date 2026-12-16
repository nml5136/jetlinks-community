import { live } from './api.ts'

// avcC stores configurationVersion followed by the profile, compatibility and level bytes.
// Inspect only the initialization segment. Network chunks can split these fields at any byte.
export async function readHeader(reader: ReadableStreamDefaultReader<Uint8Array>) {
  const chunks: Uint8Array[] = []
  let tail = new Uint8Array()
  let total = 0
  while (total < 1024 * 1024) {
    const { done, value } = await reader.read()
    if (done) break
    chunks.push(value)
    total += value.byteLength
    const bytes = new Uint8Array(tail.length + value.length)
    bytes.set(tail)
    bytes.set(value, tail.length)
    for (let i = 0; i <= bytes.length - 8; i++) {
      if (bytes[i] === 0x61 && bytes[i + 1] === 0x76 && bytes[i + 2] === 0x63 &&
          bytes[i + 3] === 0x43 && bytes[i + 4] === 1) {
        const profile = Array.from(bytes.subarray(i + 5, i + 8), n => n.toString(16).padStart(2, '0')).join('')
        return { mime: 'video/mp4; codecs="avc1.' + profile + '"', chunks }
      }
    }
    tail = bytes.slice(-7)
  }
  throw new Error('没有收到 H.264 初始化数据，请检查视频源编码')
}

function waitFor(target: EventTarget, event: string, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted()
  return new Promise((resolve, reject) => {
    function finish(e: Event) {
      target.removeEventListener(event, finish)
      target.removeEventListener('error', finish)
      signal.removeEventListener('abort', finish)
      if (e.type === event) resolve()
      else reject(signal.reason || new Error('浏览器无法解码视频流'))
    }
    target.addEventListener(event, finish)
    target.addEventListener('error', finish)
    signal.addEventListener('abort', finish)
  })
}

// A preview owns exactly one HTTP reader. Read the next chunk only after MSE has
// accepted the current one, and discard old frames even when playback is paused.
export async function play(video: HTMLVideoElement, id: string, signal: AbortSignal) {
  if (!('MediaSource' in window)) throw new Error('浏览器不支持 MSE 视频预览')
  const response = await live(id, signal)
  if (!response.body) throw new Error('视频流为空')
  const reader = response.body.getReader()
  const media = new MediaSource()
  const localUrl = URL.createObjectURL(media)
  try {
    const { mime, chunks } = await readHeader(reader)
    signal.throwIfAborted()
    if (!MediaSource.isTypeSupported(mime)) throw new Error('浏览器不支持当前 H.264 编码')
    video.src = localUrl
    await waitFor(media, 'sourceopen', signal)
    const buffer = media.addSourceBuffer(mime)
    const append = async (data: Uint8Array) => {
      signal.throwIfAborted()
      buffer.appendBuffer(data)
      await waitFor(buffer, 'updateend', signal)
    }
    for (const chunk of chunks) await append(chunk)
    while (true) {
      const { done, value } = await reader.read()
      if (done) throw new Error('视频流已中断，请重试')
      await append(value)
      const ranges = buffer.buffered
      if (!ranges.length) continue
      const end = ranges.end(ranges.length - 1)
      if (end - video.currentTime > 10) video.currentTime = Math.max(ranges.start(ranges.length - 1), end - 1)
      if (end - ranges.start(0) > 45) {
        buffer.remove(0, end - 30)
        await waitFor(buffer, 'updateend', signal)
      }
    }
  } finally {
    void reader.cancel().catch(() => {})
    if (video.src === localUrl) {
      video.pause()
      video.removeAttribute('src')
      video.load()
    }
    URL.revokeObjectURL(localUrl)
  }
}
