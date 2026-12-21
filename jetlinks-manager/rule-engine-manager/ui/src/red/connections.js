// Connection settings never become node defaults, undo history, diagnostics or export properties.
window.visualConnections = function (type, holder, input, root, tokenKey, select) {
    const plan = {
        'http request': ['httpclient', 'HTTP', 443],
        'tcp out': ['tcp', 'TCP', 9000], 'tcp request': ['tcp', 'TCP', 9000],
        'udp in': ['udpbind', 'UDP 监听', 9001], 'udp out': ['udp', 'UDP', 9001],
        'websocket-client': ['ws', 'WebSocket', 443],
        'kafka-consumer': ['kafka', 'Kafka', 9092], 'kafka-producer': ['kafka', 'Kafka', 9092],
        'rabbitmq-consumer': ['rabbit', 'RabbitMQ', 5672], 'rabbitmq-producer': ['rabbit', 'RabbitMQ', 5672],
        'rdb-operation': ['postgres', 'PostgreSQL', 5432]
    }[type]
    if (!plan) return
    const [kind, label, port] = plan
    const wrap = $('<div class="jl-connections">').insertAfter(holder)
    const toggle = $('<button type="button" class="red-ui-button">').text('新增 ' + label + ' 连接').appendTo(wrap)
    const remove = $('<button type="button" class="red-ui-button">').text('删除所选连接').appendTo(wrap)
    const form = $('<div class="jl-form">').hide().appendTo(wrap)
    const ids = {}
    function field(name, label, attrs = {}) {
        const row = $('<div class="form-row">').appendTo(form)
        $('<label>').text(label).attr('for', 'station-connection-' + name).appendTo(row)
        ids[name] = $('<input>').attr({ id: 'station-connection-' + name, autocomplete: 'off', maxlength: 64, ...attrs }).appendTo(row)
    }
    field('name', '连接名称')
    field('host', '主机', { placeholder: '域名或 IP，不含协议和路径', maxlength: 253 })
    field('port', '端口', { type: 'number', min: 1, max: 65535, value: port })
    if (!kind.startsWith('udp')) {
        field('tls', '启用 TLS', { type: 'checkbox', style: 'width:auto' })
        ids.tls.prop('checked', kind === 'httpclient' || kind === 'ws')
    }
    if (kind === 'postgres') {
        field('database', '数据库')
        field('table', '目标表')
        $('<p class="station-hint">').text('选择 public 下的表并使用专用账号。自定义 SQL 可以读写该表。批量写入需要主键。按键操作需要 data_key、content 和 updated_at 三列。').appendTo(form)
    }
    if (!['udpbind', 'udp', 'tcp'].includes(kind)) {
        field('username', '用户名', { maxlength: 128 })
        field('password', '密码', { type: 'password', autocomplete: 'new-password', maxlength: 256 })
    }
    $('<p class="station-hint">').text('保存会立即创建共享连接，取消编辑不会撤销。凭据仅存储在服务端，远程认证需要 TLS。').appendTo(form)
    const save = $('<button type="button" class="red-ui-button red-ui-button-primary">').text('保存连接').appendTo(form)
    const hint = $('<p class="jl-feedback" role="status">').appendTo(wrap)
    const selectedId = () => (input.val() || '').split(':')[1]
    const sync = () => remove.toggle(!!RED.settings.visualRemoveConnection && /^[a-f0-9]{32}$/.test(selectedId() || ''))
    input.on('change', sync)
    sync()
    toggle.on('click', () => {
        ids.password?.val('')
        form.toggle()
        hint.text('')
    })
    async function request(method, suffix = '', body) {
        const response = await fetch(new URL('connections' + suffix, root), {
            method, headers: { [tokenKey]: localStorage.getItem(tokenKey), 'Content-Type': 'application/json' },
            body, redirect: 'error'
        })
        const data = await response.json().catch(() => ({}))
        if (!response.ok) throw new Error(data.message || '连接操作失败')
        return data.result || data
    }
    save.on('click', async () => {
        const data = { kind }
        for (const [key, control] of Object.entries(ids)) data[key] = control.val()
        data.port = Number(data.port)
        data.tls = ids.tls?.prop('checked') || false
        if (!data.name.trim() || !data.host.trim() || !data.port) return hint.text('请填写连接名称、主机与端口')
        save.prop('disabled', true)
        try {
            const item = await request('POST', '', JSON.stringify(data))
            if (!item.value) throw new Error('未返回连接 ID')
            select(item.value)
            form.hide()
            hint.text('')
        } catch (error) {
            hint.text(error.message)
        } finally {
            ids.password?.val('')
            save.prop('disabled', false)
        }
    })
    remove.on('click', async () => {
        const id = selectedId()
        if (!/^[a-f0-9]{32}$/.test(id || '') ||
            !window.confirm('删除此共享连接会导致引用它的流程停用或校验失败，确认删除？')) return
        remove.prop('disabled', true)
        try {
            await request('DELETE', '/' + id)
            select('')
            hint.text('')
        } catch (error) {
            hint.text(error.message)
        } finally {
            remove.prop('disabled', false)
        }
    })
}
