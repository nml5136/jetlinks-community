import { cp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { applyPatch } from 'diff'
import { minify } from 'terser'

const client = 'node_modules/@node-red/editor-client'
const text = path => readFile(path, 'utf8').then(value => value.replace(/\r\n/g, '\n'))
const source = applyPatch(await text(client + '/public/red/red.js'), await text('station.patch'), { fuzzFactor: 0 })
if (!source) throw new Error('Editor patch does not match the pinned Node-RED source')
const result = await minify(source, {
  compress: false,
  mangle: false,
  format: { comments: /@license|@preserve|Copyright/ },
})
await rm('dist', { recursive: true, force: true })
await mkdir('dist/red', { recursive: true })
await cp(client + '/public/vendor', 'dist/vendor', { recursive: true })
for (const name of ['about', 'images', 'keymap.json', 'style.min.css', 'tours']) {
  await cp(client + '/public/red/' + name, 'dist/red/' + name, { recursive: true })
}
await cp('src', 'dist', { recursive: true })
await cp(client + '/LICENSE', 'dist/LICENSE-Node-RED.txt')
await writeFile('dist/red/red.min.js', result.code)
