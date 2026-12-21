// Station authentication is read from the existing same-origin session, never the URL.
$(function () {
    const tokenKey = 'X-Access-Token'
    const root = new URL('./', location.href)
    const apiBasePath = new URL('../', root).href.replace(/\/$/, '')
    const id = /^#flow\/(vf-[0-9a-f]{32})$/.exec(location.hash)?.[1]
    const published = new URLSearchParams(location.search).get('view') === 'published'
    const host = document.getElementById('red-ui-editor')
    const fail = message => {
        host.replaceChildren()
        $('<div class="station-notice">').text(message).appendTo(host)
    }
    const unauthorized = () => fail('登录状态已失效，请从规则编排列表重新打开。')
    if (!id) return fail('没有指定有效的流程，请从规则编排列表打开。')
    if (!localStorage.getItem(tokenKey)) return unauthorized()

    function report(issue) {
        const message = [issue.nodeId, issue.field, issue.message || '请求失败'].filter(Boolean).join(' · ')
        RED.notify($('<span>').text(message).html(), { type: 'error', timeout: 8000 })
        if (issue.nodeId && RED.nodes.node(issue.nodeId)) RED.view.reveal(issue.nodeId)
    }
    function conflict() {
        RED.notify('草稿已被其他人更新。当前修改已保留，请先在新窗口核对最新版本。', {
            type: 'warning', fixed: true,
            buttons: [{
                text: '查看最新版本',
                click() { window.open(location.href, '_blank', 'noopener') }
            }]
        })
    }
    async function validate() {
        if (RED.nodes.dirty()) return report({ message: '请先保存当前修改，再校验草稿。' })
        try {
            const response = await $.ajax({
                url: apiBasePath + '/rule-engine/instance/' + id + '/_validate',
                type: 'POST', contentType: 'application/json',
                data: JSON.stringify({ rev: RED.nodes.version() })
            })
            const result = response.result || response
            if (result.valid) RED.notify('流程校验通过，可以在规则编排列表提交审核。', 'success')
            else report(result.errors[0])
        } catch (error) {
            report(error.responseJSON || {})
        }
    }
    // The upstream dialogs read and write raw flows. Use the station preflight and published export instead.
    function setupTransfers() {
        const importing = () => RED.notify('请从规则编排列表导入流程，先检查兼容性和站端资源。', 'warning')
        const exporting = () => RED.notify('请从版本管理导出已发布流程。', 'warning')
        for (const action of ['import', 'library-import', 'examples-import']) {
            RED.actions.add('core:show-' + action + '-dialog', importing)
        }
        for (const action of ['export', 'library-export']) {
            RED.actions.add('core:show-' + action + '-dialog', exporting)
        }
        for (const type of ['dragover', 'drop']) {
            document.addEventListener(type, event => {
                if (!event.dataTransfer?.types.includes('Files')) return
                event.preventDefault()
                if (type === 'drop') importing()
            })
        }
    }

    // Keep editing gestures disabled, but let operators reach nodes outside the visible area.
    function showPublishedNodes() {
        const palette = $('#red-ui-palette')
        palette.children().attr('inert', '')
        const outline = $('<nav class="station-outline" aria-label="已发布节点">').appendTo(palette)
        const nodes = []
        RED.nodes.eachNode(node => nodes.push(node))
        $('<strong>').text('流程节点 (' + nodes.length + ')').appendTo(outline)
        nodes.sort((a, b) => a.x - b.x || a.y - b.y)
        nodes.forEach(node => {
            const label = node.name || RED.utils.getNodeLabel(node, node.type)
            const item = $('<button type="button">').text(label).attr('title', label).appendTo(outline)
            item.on('click', () => {
                outline.find('[aria-current]').removeAttr('aria-current')
                item.attr('aria-current', 'true')
                RED.view.reveal(node.id)
                RED.view.select(node.id)
                RED.sidebar.info.refresh(node)
            })
        })
    }
    function ready() {
        const editable = RED.settings.visualEditable
        const bar = $('.red-ui-header-toolbar')
        const label = $('<li class="station-mode">').text(editable ? '草稿' : '已发布 · 只读').prependTo(bar)
        if (editable) {
            if (RED.settings.visualValidate) {
                $('<li><button type="button" id="station-validate">校验</button></li>')
                    .on('click', validate).insertAfter(label)
            }
            RED.events.on('workspace:dirty', ev => label.text(ev.dirty ? '草稿 · 未保存' : '草稿'))
            window.addEventListener('beforeunload', event => {
                if (!RED.nodes.dirty()) return
                event.preventDefault()
                event.returnValue = ''
            })
        } else {
            document.body.classList.add('station-readonly')
            $('#red-ui-header-button-deploy, #red-ui-header-button-sidemenu').closest('li').remove()
            $('#red-ui-workspace, #red-ui-sidebar').attr('inert', '')
            showPublishedNodes()
            window.addEventListener('keydown', event => event.stopImmediatePropagation(), true)
        }
    }

    function selectResource(field, options = [], value, prefix = '#node-input-') {
        const input = $(prefix + field).empty()
        if (!value) $('<option>').val('').text('请选择本站资源').appendTo(input)
        if (value && !options.some(item => item.value === value)) {
            // Keep an old draft editable when the station withdraws a mapping. Never silently retarget it.
            $('<option>').val(value).text('不可用 · ' + value).appendTo(input)
        }
        for (const item of options) $('<option>').val(item.value).text(item.label).appendTo(input)
        input.val(value || '')
    }
    async function lookup(kind, params, signal) {
        const url = new URL('resources/' + kind, root)
        url.search = new URLSearchParams(params)
        const response = await fetch(url, {
            signal, redirect: 'error', cache: 'no-store',
            headers: { [tokenKey]: localStorage.getItem(tokenKey), Accept: 'application/json' }
        })
        const body = await response.json()
        if (!response.ok || !Array.isArray(body.result || body)) {
            throw new Error(body.message || '资源加载失败，请检查登录状态和查询权限。')
        }
        return body.result || body
    }
    function resource(node, field, aliases = [], prefix = '#node-input-') {
        const input = $(prefix + field)
        const holder = $('<div class="jl-resources">').insertAfter(input.closest('.form-row'))[0]
        input.closest('.form-row').hide()
        const operationField = $('#node-input-operation')
        let operation = operationField.val() || node.operation
        let dispose
        function draw(value) {
            dispose?.()
            const update = selected => {
                selectResource(field, selected.startsWith('@') ? [{ value: selected, label: selected }] : aliases, selected, prefix)
                input.trigger('change')
            }
            update(value)
            dispose = window.JetLinksVisualPicker.mount(holder, { type: node.type, operation }, value, lookup, update, aliases)
        }
        draw(node[field] || '')
        if (node.type === 'device-message-sender') operationField.on('change', () => {
            if (operation === operationField.val()) return
            operation = operationField.val()
            draw('')
        })
        if (RED.settings.visualConnections) {
            window.visualConnections(node.type, holder, input, root, tokenKey, value => draw(value))
        }
        const observer = new MutationObserver(() => {
            if (!holder.isConnected) {
                observer.disconnect()
                dispose?.()
            }
        })
        observer.observe(document.body, { childList: true, subtree: true })
    }
    function related(node, field) {
        const options = []
        RED.nodes.eachNode(other => {
            if (other.id === node.id || other.z !== node.z || other.d || other.type === 'comment') return
            if (field === 'link' && other.type !== 'link in') return
            options.push({ value: other.id, label: (other.name || RED.utils.getNodeLabel(other, other.type)) + ' · ' + other.id })
        })
        const input = $('#node-input-' + field)
        const links = field === 'link'
        const refs = node[links ? 'links' : 'scope']
        const current = refs?.length ? refs : node[field] ? [node[field]] : []
        const selected = $('<select multiple size="5" id="station-related" aria-label="关联节点">')
            .insertAfter(input.hide())
        for (const item of options) $('<option>').val(item.value).text(item.label).appendTo(selected)
        for (const id of current) {
            if (!options.some(item => item.value === id)) $('<option>').val(id).text('不可用 · ' + id).appendTo(selected)
        }
        const all = $('#node-input-watchAll')
        if (!links && node.scope === null) all.prop('checked', true)
        function update() {
            const every = !links && all.prop('checked')
            selected.prop('disabled', every)
            const ids = every ? [] : selected.val() || []
            input.empty().append($('<option>').val(ids[0] || '')).val(ids[0] || '').trigger('change')
        }
        selected.val(current).on('change', update)
        all.on('change', update)
        update()
    }
    // Older imports may omit values with a parser default. Opening a panel must not replace those with empty strings.
    function defaults(node, fields) {
        for (const [key, value] of Object.entries(fields)) {
            if (node[key] == null) $('#node-input-' + key).val(value)
        }
    }
    function transport(node) {
        const input = key => $('#node-input-' + key)
        const visible = (key, show) => input(key).closest('.form-row').toggle(!!show)
        const request = node.type === 'http request'
        function update() {
            const hasBody = !request || !['GET', 'HEAD'].includes(input('method').val())
            const form = request && input('bodyType').val() === 'formBody'
            visible('bodyType', hasBody)
            visible('send', hasBody && !form)
            visible('body', hasBody && !form && input('send').val() === 'template')
            visible('encoding', node.type !== 'http response' || input('contentType').val() === 'application/octet-stream')
            visible('tokenPath', input('authType').val() === 'oauth2')
            visible('scope', input('authType').val() === 'oauth2')
            visible('splitc', input('out').val() === 'count')
            const exchange = input('exchange').val()?.trim()
            visible('routingKey', exchange)
            visible('queue', !exchange)
            const template = input('channel').val()?.startsWith('@t:')
            visible('variables', template)
        }
        for (const key of ['send', 'method', 'out', 'bodyType', 'contentType', 'authType', 'channel', 'exchange']) {
            input(key).on('change input', update)
        }
        update()
    }
    function parameters(node, key) {
        const notify = key === 'variables'
        const source = $('#node-input-' + (notify ? 'channel' : 'resource'))
        const input = $('#node-input-' + key)
        const holder = $('<div class="station-parameters">').insertBefore(input.closest('.form-row'))
        const status = $('<p class="station-hint">').appendTo(holder)
        const form = $('<div>').appendTo(holder)
        const prefix = notify ? '@t:' : '@plugin:'
        let chosen = source.val(), request
        function values() {
            try {
                const parsed = JSON.parse(input.val() || '{}')
                return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : null
            } catch { return null }
        }
        function sync() {
            const object = values()
            form.find('input').each(function () {
                const name = this.dataset.parameter
                this.disabled = !object
                this.value = object && Object.hasOwn(object, name) ? object[name] : ''
            })
        }
        input.on('input', sync)
        async function refresh() {
            request?.abort()
            const ref = source.val()
            form.empty()
            status.empty()
            if (!ref?.startsWith(prefix)) return
            if (chosen && chosen !== ref) input.val(notify ? '' : '{}')
            chosen = ref
            const controller = request = new AbortController()
            try {
                const list = await lookup(notify ? 'template-variables' : 'plugin-parameters',
                    { parent: ref.slice(prefix.length), page: 0 }, controller.signal)
                if (controller.signal.aborted || !holder[0].isConnected) return
                if (list.length) status.text(notify ? '留空时沿用同名消息字段。可用 {{value}} 引用上游值。' : '以下参数来自所选插件。请勿在流程中填写凭据。')
                for (const item of list) {
                    if (!/^[A-Za-z][\w-]{0,62}$/.test(item.id) || /token|cookie|authorization|password|api[-_]?key|secret/i.test(item.id)) continue
                    const row = $('<div class="form-row">').appendTo(form)
                    const id = 'station-parameter-' + item.id
                    $('<label>').attr('for', id).text(item.label || item.id).appendTo(row)
                    const field = $('<input type="text">').attr({id, placeholder: item.id, 'data-parameter': item.id}).appendTo(row)
                    field.on('input', () => {
                        const object = values()
                        if (!object) return
                        if (field.val()) object[item.id] = field.val()
                        else delete object[item.id]
                        input.val(JSON.stringify(object)).trigger('change')
                    })
                }
                sync()
            } catch {
                if (!controller.signal.aborted) status.text('参数说明暂时无法加载，可以在下方填写 JSON。')
            }
        }
        source.on('change', refresh)
        refresh()
        return () => request?.abort()
    }
    function code(field, language, initial) {
        const input = $('#node-input-' + field).val(initial)
        const box = $('<div class="node-text-editor station-code">').attr('id', 'station-editor-' + field).insertAfter(input)
        let editor
        try {
            editor = RED.editor.createEditor({
                id: box.attr('id'), mode: 'ace/mode/' + language, value: initial, focus: false,
                options: { minimap: { enabled: false }, automaticLayout: true, wordWrap: 'on', fontSize: 13 }
            })
            input.hide()
        } catch {
            box.remove()
            input.show()
        }
        return {
            get: () => editor ? editor.getValue() : input.val(),
            set: text => editor ? editor.setValue(text) : input.val(text),
            resize: () => editor?.resize?.(),
            close(save) {
                if (save && editor) input.val(editor.getValue())
                editor?.destroy?.()
                editor = null
            }
        }
    }
    async function columns(ref, signal) {
        const id = /^@db:([a-f0-9]{32})$/.exec(ref)?.[1]
        if (!id) throw new Error('请先选择已授权的 PostgreSQL 表连接')
        const response = await fetch(new URL('connections/' + id + '/columns', root), {
            signal, redirect: 'error', cache: 'no-store',
            headers: { [tokenKey]: localStorage.getItem(tokenKey), Accept: 'application/json' }
        })
        const body = await response.json()
        const schema = body.result || body
        if (!response.ok || !Array.isArray(schema.columns)) throw new Error('无法读取表结构，请检查连接与权限')
        return schema
    }
    window.visualStation = { ready, unauthorized, error: report, conflict, selectResource, resource, related, defaults, transport, parameters, setupTransfers, code, columns }
    RED.init({ apiRootUrl: root.href, apiBasePath, tokenKey, flowId: id, published })
})
