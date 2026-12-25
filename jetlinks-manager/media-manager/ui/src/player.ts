import { live, request } from './api.ts'
import { preferredMode, readHeader, type PlaybackMode } from './mp4.ts'
export { readHeader } from './mp4.ts'

class DecodeError extends Error {
  constructor() { super('浏览器无法解码视频流') }
}

function waitFor(target: EventTarget, event: string, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted()
  return new Promise((resolve, reject) => {
    function finish(e: Event) {
      target.removeEventListener(event, finish)
      target.removeEventListener('error', finish)
      signal.removeEventListener('abort', finish)
      if (e.type === event) resolve()
      else reject(signal.reason || new DecodeError())
    }
    target.addEventListener(event, finish)
    target.addEventListener('error', finish)
    signal.addEventListener('abort', finish)
  })
}

// A failed decoder gets at most one full fallback. Never retry auth, transport or cancellation errors.
export async function play(video: HTMLVideoElement, id: string, signal: AbortSignal, stream?: string) {
  if (!('MediaSource' in window)) throw new Error('浏览器不支持 MSE 视频预览')
  let mode: PlaybackMode = 'native'
  for (;;) {
    signal.throwIfAborted()
    try {
      mode = await attempt(video, id, signal, mode, stream)
    } catch (error) {
      if (signal.aborted || stream || mode === 'h264' || !(error instanceof DecodeError)) throw error
      mode = 'h264'
    }
  }
}

async function attempt(video: HTMLVideoElement, id: string, parent: AbortSignal,
                       mode: PlaybackMode, stream?: string): Promise<PlaybackMode> {
  const session = new AbortController()
  const signal = session.signal
  const abort = () => session.abort(parent.reason)
  const decodeError = () => session.abort(new DecodeError())
  parent.addEventListener('abort', abort, { once: true })
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined
  let localUrl: string | undefined
  let startup: number | undefined
  try {
    const response = stream ? await request(stream, signal, 'video/mp4') : await live(id, signal, mode)
    if (!response.body) throw new Error('视频流为空')
    reader = response.body.getReader()
    const header = await readHeader(reader)
    signal.throwIfAborted()
    const desired = preferredMode(header, mime => MediaSource.isTypeSupported(mime))
    if (desired !== 'native') {
      if (stream || mode === 'h264') throw new Error('此浏览器不支持当前视频或音频编码')
      return mode === 'audio' ? 'h264' : desired
    }

    const media = new MediaSource()
    localUrl = URL.createObjectURL(media)
    video.addEventListener('error', decodeError)
    video.src = localUrl
    await waitFor(media, 'sourceopen', signal)
    // Some browsers advertise HEVC but cannot initialise the hardware decoder.
    startup = window.setTimeout(() => {
      if (video.readyState < HTMLMediaElement.HAVE_CURRENT_DATA) decodeError()
    }, 6500)
    const buffer = media.addSourceBuffer(header.mime)
    const append = async (data: Uint8Array) => {
      signal.throwIfAborted()
      buffer.appendBuffer(data)
      await waitFor(buffer, 'updateend', signal)
    }
    for (const chunk of header.chunks) await append(chunk)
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
  } catch (error) {
    if (signal.aborted) throw signal.reason
    if (error instanceof DOMException && error.name === 'NotSupportedError') throw new DecodeError()
    throw error
  } finally {
    clearTimeout(startup)
    parent.removeEventListener('abort', abort)
    video.removeEventListener('error', decodeError)
    session.abort()
    void reader?.cancel().catch(() => {})
    if (localUrl) {
      if (video.src === localUrl) {
        video.pause()
        video.removeAttribute('src')
        video.load()
      }
      URL.revokeObjectURL(localUrl)
    }
  }
}

// Keep RTSP credentials and decoding on the station. Only JPEGs cross the browser boundary.
export async function playMjpeg(canvas: HTMLCanvasElement, url: string, signal: AbortSignal, ready: () => void) {
  const response = await request(url, signal, 'multipart/x-mixed-replace')
  const ctx = canvas.getContext('2d')
  if (!response.body || !ctx) throw new Error('浏览器无法显示视频流')
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let data = new Uint8Array()
  try {
    for (;;) {
      const { done, value } = await reader.read()
      if (done) throw new Error('RTSP 视频已断开，请检查摄像机地址、凭据和网络')
      const next = new Uint8Array(data.length + value.length)
      next.set(data)
      next.set(value, data.length)
      data = next
      while (data.length) {
        const header = decoder.decode(data.subarray(0, 256))
        const pos = header.indexOf('\r\n\r\n')
        if (pos < 0 && data.length < 256) break
        const size = Number(header.match(/Content-Length: (\d+)/i)?.[1])
        if (pos < 0 || !size || size > 16 * 1024 * 1024) throw new Error('视频数据格式无效')
        const end = pos + 4 + size
        if (end > data.length) break
        const image = await createImageBitmap(new Blob([data.slice(pos + 4, end)], { type: 'image/jpeg' }))
        try {
          signal.throwIfAborted()
          if (canvas.width !== image.width || canvas.height !== image.height) {
            canvas.width = image.width
            canvas.height = image.height
          }
          ctx.drawImage(image, 0, 0)
          ready()
        } finally { image.close() }
        data = data.slice(end)
      }
    }
  } finally { void reader.cancel().catch(() => {}) }
}
