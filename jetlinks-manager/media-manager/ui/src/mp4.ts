const maxHeader = 1024 * 1024
const hex = (n: number) => n.toString(16).padStart(2, '0')
const typeAt = (data: Uint8Array, offset: number) =>
  String.fromCharCode(...data.subarray(offset, offset + 4))
const sizeAt = (data: Uint8Array, start: number) =>
  new DataView(data.buffer, data.byteOffset + start, 4).getUint32(0)

function hevc(entry: string, config: Uint8Array) {
  // RFC 6381 / ISO 14496-15: profile compatibility flags are written in reverse bit order.
  const profile = config[1]
  let flags = 0
  for (let i = 0; i < 32; i++) flags += 2 ** i * ((config[2 + (i >> 3)] >> (7 - i % 8)) & 1)
  const constraints = Array.from(config.subarray(6, 12))
  while (constraints.length && !constraints.at(-1)) constraints.pop()
  const space = ['', 'A', 'B', 'C'][profile >> 6]
  return [entry, space + (profile & 31), flags.toString(16).toUpperCase(),
    (profile & 32 ? 'H' : 'L') + config[12], ...constraints.map(x => hex(x).toUpperCase())].join('.')
}

// Follow the ES, DecoderConfig and DecoderSpecificInfo descriptors to the AAC AudioSpecificConfig.
function aac(data: Uint8Array) {
  let i = 4
  function descriptor(tag: number) {
    if (data[i++] !== tag) return false
    for (let n = 0; n < 4 && i < data.length; n++) if (!(data[i++] & 128)) return true
    return false
  }
  if (!descriptor(3)) return
  i += 2
  const flags = data[i++]
  if (flags & 128) i += 2
  if (flags & 64) i += 1 + data[i]
  if (flags & 32) i += 2
  if (!descriptor(4) || data[i] !== 0x40) return
  i += 13
  if (!descriptor(5) || !data[i]) return
  return 'mp4a.40.' + (data[i] >> 3)
}

export function codecs(moov: Uint8Array) {
  let video = ''
  let audio = ''
  function visit(box: Uint8Array, start: number, parent = '') {
    for (let i = start; i + 8 <= box.length;) {
      const size = sizeAt(box, i)
      if (size < 8 || i + size > box.length) throw new Error('视频初始化片段不完整')
      const type = typeAt(box, i + 4)
      const body = box.subarray(i + 8, i + size)
      if (['moov', 'trak', 'mdia', 'minf', 'stbl'].includes(type)) visit(body, 0)
      else if (type === 'stsd') visit(body, 8)
      else if (['avc1', 'avc3', 'hvc1', 'hev1'].includes(type)) visit(body, 78, type)
      else if (type === 'avcC' && body.length >= 4 && body[0] === 1) {
        video = (parent || 'avc1') + '.' + Array.from(body.subarray(1, 4), hex).join('')
      } else if (type === 'hvcC' && body.length >= 13 && body[0] === 1) video = hevc(parent, body)
      else if (type === 'mp4a') {
        audio = 'mp4a'
        visit(body, 28, type)
      } else if (type === 'esds' && parent === 'mp4a') audio = aac(body) || audio
      else if (['alaw', 'ulaw', 'Opus'].includes(type)) audio = type
      i += size
    }
  }
  visit(moov, 0)
  if (!video) throw new Error('未识别到 H.264 或 H.265 视频轨道')
  const mime = 'video/mp4; codecs="' + (audio ? video + ', ' + audio : video) + '"'
  return { video, audio, mime }
}

// Never decide from the first video track alone: the audio entry may be in a later network chunk.
export async function readHeader(reader: ReadableStreamDefaultReader<Uint8Array>) {
  const chunks: Uint8Array[] = []
  let data = new Uint8Array(4096)
  let total = 0
  let offset = 0
  while (total < maxHeader) {
    const { done, value } = await reader.read()
    if (done) break
    chunks.push(value)
    const part = value.subarray(0, maxHeader - total)
    if (total + part.length > data.length) {
      const larger = new Uint8Array(Math.max(total + part.length, data.length * 2))
      larger.set(data)
      data = larger
    }
    data.set(part, total)
    total += part.length
    while (offset + 8 <= total) {
      const size = sizeAt(data, offset)
      const type = typeAt(data, offset + 4)
      if (size < 8 || size > maxHeader - offset) throw new Error('H.264 / H.265 视频初始化片段无效')
      if (offset + size > total) break
      if (type === 'moov') {
        return { ...codecs(data.subarray(offset, offset + size)), chunks }
      }
      offset += size
    }
  }
  throw new Error('没有收到完整的 H.264 / H.265 初始化数据')
}

export type PlaybackMode = 'native' | 'audio' | 'h264'

export function preferredMode(header: ReturnType<typeof codecs>, supported: (mime: string) => boolean): PlaybackMode {
  const { video, audio, mime } = header
  if ((!audio || audio.startsWith('mp4a.40.')) && supported(mime)) return 'native'
  if (audio && supported('video/mp4; codecs="' + video + ', mp4a.40.2"')) return 'audio'
  return 'h264'
}
