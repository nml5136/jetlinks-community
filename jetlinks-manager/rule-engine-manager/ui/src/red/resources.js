// DOM-only picker, also used by the import dialog. Persist identifiers only, never entity or connection data.
(function () {
    const schemes = {
        'device-property': ['products', 'devices', 'properties'],
        'device-event': ['products', 'devices', 'events'],
        'device-state': ['products', 'devices'],
        'device-info': ['products', 'devices'],
        'alarm-state': ['products', 'devices', 'alarm-inputs'],
        alarm: ['alarms'],
        notify: ['notifiers', 'templates'],
        'device-message-sender': ['products', 'devices', 'commands'],
        'point-collect': ['channels', 'collectors', 'points'],
        'device-gateway': ['gateway'],
        'mqtt in': ['mqtt'], 'mqtt out': ['mqtt'],
        'http in': ['httpserver'], 'http request': ['httpclient'],
        'tcp in': ['tcpserver'], 'tcp out': ['tcp'], 'tcp request': ['tcp'],
        'udp in': ['udpbind'], 'udp out': ['udp'],
        'websocket-client': ['ws'], 'websocket-listener': ['httpserver'],
        'kafka-consumer': ['kafka'], 'kafka-producer': ['kafka'],
        'rabbitmq-consumer': ['rabbit'], 'rabbitmq-producer': ['rabbit'],
        'rdb-operation': ['db'], plugin: ['plugin']
    }
    const labels = {
        products: '产品', devices: '设备', properties: '属性', events: '事件 / 字段',
        'alarm-inputs': '告警配置', alarms: '告警配置', notifiers: '通知配置', templates: '通知模板',
        recipients: '站内信接收人', commands: '属性 / 功能', channels: '采集通道',
        collectors: '采集器', points: '点位', gateway: '设备网关', mqtt: 'MQTT 客户端',
        httpserver: 'HTTP 服务', httpclient: 'HTTP 连接', kafka: 'Kafka 连接',
        tcpserver: 'TCP 服务', tcp: 'TCP 目标', udpbind: 'UDP 监听地址', udp: 'UDP 目标', ws: 'WebSocket 目标',
        rabbit: 'RabbitMQ 连接', db: '数据表', plugin: '插件'
    }
    const create = (tag, attrs, text) => {
        const item = document.createElement(tag)
        for (const [key, value] of Object.entries(attrs)) item.setAttribute(key, value)
        if (text) item.textContent = text
        return item
    }
    function selectedIds(value) {
        const [prefix, a, b, c, d] = value.split(':')
        switch (prefix) {
            case '@s': return [b, c, a]
            case '@e': return [a, b, d === '-' ? c : c + '.' + d]
            case '@m': return [a, b, d]
            default: return [a, b, c]
        }
    }
    function mount(host, node, current, lookup, change, aliases = []) {
        const scheme = schemes[node.type]
        if (!scheme) return
        const requests = new Set()
        let disposed = false
        let generation = 0
        const frame = create('div', { class: 'jl-picker' })
        const main = create('div', {})
        const hint = create('div', { class: 'jl-feedback', role: 'status' })
        const hasAlias = current && !current.startsWith('@')
        const modes = node.type === 'notify' ? [['template', '通知模板'], ['inbox', '首次告警站内信']] : [['dynamic', '在线选择']]
        if (aliases.length || hasAlias) modes.push(['alias', '已有别名'])
        const mode = create('select', { 'aria-label': '资源方式', 'data-resource': 'mode' })
        for (const [key, name] of modes) mode.add(new Option(name, key))
        mode.value = hasAlias ? 'alias' : current.startsWith('@n:') ? 'inbox' : modes[0][0]
        if (modes.length > 1) {
            const row = create('label', { class: 'jl-mode' })
            row.append(create('span', {}, node.type === 'notify' ? '通知方式' : '资源方式'), mode)
            frame.append(row)
        }
        frame.append(main, hint)
        host.replaceChildren(frame)

        function choose(starting) {
            const token = ++generation
            requests.forEach(controller => controller.abort())
            main.replaceChildren()
            hint.textContent = ''
            if (mode.value === 'alias') {
                const alias = create('select', { 'aria-label': '已有别名', 'data-resource': 'alias' })
                alias.add(new Option('请选择已有别名', ''))
                if (starting && !aliases.some(o => o.value === starting)) alias.add(new Option('不可用 · ' + starting, starting))
                aliases.forEach(o => alias.add(new Option(o.label, o.value)))
                alias.value = starting
                alias.onchange = () => change(alias.value)
                main.append(alias)
                return
            }
            const path = mode.value === 'inbox' ? ['recipients'] : scheme
            const initial = selectedIds(starting)
            const ids = []
            function level(index, restoring) {
                const kind = path[index]
                const title = labels[kind]
                const row = create('div', { class: 'jl-choice' })
                const select = create('select', { 'aria-label': title, 'data-resource': kind })
                const search = create('input', { type: 'search', 'aria-label': '搜索' + title, placeholder: '按名称或 ID 搜索', maxlength: '64' })
                const previous = create('button', { type: 'button', title: '上一页', 'aria-label': '上一页' }, '‹')
                const next = create('button', { type: 'button', title: '下一页', 'aria-label': '下一页' }, '›')
                const reload = create('button', { type: 'button', title: '刷新', 'aria-label': '刷新' }, '↻')
                const tools = create('div', { class: 'jl-search' })
                tools.append(search, previous, next, reload)
                row.append(create('span', {}, title), select, tools)
                main.append(row)
                let parent = kind === 'alarm-inputs' ? '' : ids.join(':')
                if (kind === 'commands') parent += ':' + (node.operation || 'read')
                let request, timer, page = 0, selected = restoring ? initial[index] : ''
                let items = []
                const live = () => !disposed && token === generation && main.contains(row)
                function advance(resume) {
                    const item = items.find(item => item.id === selected)
                    if (!item) return
                    ids[index] = item.id
                    if (index === path.length - 1) {
                        const value = kind === 'alarm-inputs' ? ['@s', item.id, ids[0], ids[1]].join(':') : item.value
                        if (!resume) change(value)
                        else if (value !== starting) hint.textContent = '所选资源已变更，请重新选择后保存。'
                    } else level(index + 1, resume)
                }
                select.onchange = () => {
                    while (row.nextSibling) row.nextSibling.remove()
                    hint.textContent = ''
                    selected = select.value
                    ids.length = index
                    change('')
                    advance(false)
                }
                async function load(initialLoad) {
                    if (!live()) return
                    request?.abort()
                    const controller = request = new AbortController()
                    requests.add(controller)
                    select.disabled = next.disabled = previous.disabled = true
                    select.replaceChildren(new Option('加载中…', ''))
                    try {
                        const fetchPage = (id, search, page) => lookup(kind, { parent, id, search, page }, controller.signal)
                        const rows = await fetchPage('', search.value.trim(), page)
                        const pageSize = rows.length
                        if (selected && !rows.some(item => item.id === selected)) {
                            rows.unshift(...await fetchPage(selected, '', 0))
                        }
                        if (!live() || controller !== request) return
                        items = rows
                        select.replaceChildren(new Option(rows.length ? '请选择' + title : '暂无可用' + title, ''))
                        for (const item of rows) select.add(new Option(item.label === item.id ? item.label : item.label + ' · ' + item.id, item.id))
                        if (selected && !rows.some(item => item.id === selected)) {
                            select.add(new Option('已不可用 · ' + selected, selected))
                            hint.textContent = '原选择已失效，请重新选择。'
                        } else if (!rows.length) {
                            hint.textContent = '未找到' + title + '，请检查资源是否已创建并启用，或更换搜索条件。'
                        } else {
                            hint.textContent = ''
                        }
                        select.value = selected || ''
                        select.disabled = false
                        previous.disabled = page === 0
                        next.disabled = pageSize < 40 || page >= 999
                        if (initialLoad && selected) advance(true)
                    } catch (error) {
                        if (!live() || controller.signal.aborted) return
                        select.replaceChildren(new Option('加载失败', ''))
                        hint.textContent = error.message || '资源查询失败，请刷新重试。'
                    } finally {
                        requests.delete(controller)
                    }
                }
                search.oninput = () => {
                    clearTimeout(timer)
                    timer = setTimeout(() => { page = 0; load(false) }, 250)
                }
                previous.onclick = () => { page--; load(false) }
                next.onclick = () => { page++; load(false) }
                reload.onclick = () => { page = 0; load(!row.nextSibling && restoring) }
                load(restoring)
            }
            level(0, !!starting)
        }
        mode.onchange = () => { change(''); choose('') }
        choose(current)
        return () => {
            disposed = true
            requests.forEach(controller => controller.abort())
        }
    }
    window.JetLinksVisualPicker = { mount }
})()
