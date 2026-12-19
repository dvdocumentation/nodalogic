function showTime(time, epoch) {
    const date = new Date(Number(epoch) * 1000);
    time.dateTime = date.toISOString();
    time.textContent = date.toLocaleString();
}

document.querySelectorAll('time[data-epoch]').forEach(time => {
    showTime(time, time.dataset.epoch);
});

document.querySelector('[data-copy-id]')?.addEventListener('click', async event => {
    const button = event.currentTarget;
    const id = document.querySelector('#local-exchange-id');
    try {
        await navigator.clipboard.writeText(id.textContent);
        button.textContent = 'ID скопирован';
    } catch {
        const range = document.createRange();
        range.selectNodeContents(id);
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        button.textContent = 'ID выделен';
    }
});

document.querySelector('[data-secret]')?.addEventListener('click', event => {
    const button = event.currentTarget;
    const secret = button.parentElement.querySelector('[name=secret]');
    secret.type = 'text';
    secret.value = button.dataset.secret;
    secret.select();
});

document.querySelectorAll('[data-existing-key]').forEach(button => {
    button.addEventListener('click', async () => {
        const key = button.parentElement.querySelector('[data-key-value]');
        const error = button.parentElement.querySelector('[data-key-error]');
        error.hidden = true;
        if (!key.hidden) {
            key.hidden = true;
            key.value = '';
            button.textContent = 'Показать общий ключ';
            return;
        }
        try {
            const body = new URLSearchParams({action: 'show_key', peer: button.dataset.existingKey, csrf: button.dataset.csrf});
            const response = await fetch(window.location.pathname, {method: 'POST', body, cache: 'no-store'});
            if (!response.ok) throw new Error('Не удалось получить ключ.');
            key.value = (await response.json()).secret;
            key.hidden = false;
            key.select();
            button.textContent = 'Скрыть общий ключ';
        } catch (failure) {
            error.textContent = failure.message;
            error.hidden = false;
        }
    });
});

const classCatalog = JSON.parse(document.querySelector('#exchange-class-catalog').textContent);
const nodeOptionsUrl = document.querySelector('[data-exchange-options-url]').dataset.exchangeOptionsUrl;

function fillOptions(select, placeholder, options, value) {
    select.replaceChildren(new Option(placeholder, ''));
    options.forEach(([key, label]) => select.add(new Option(label, key)));
    select.value = options.some(([key]) => key === value) ? value : '';
}

function configureNodePicker(row, rule, getField, getConfigUid) {
    const source = row.querySelector('[data-node-config]');
    const cls = row.querySelector('[data-node-class]');
    const selected = row.querySelector('[data-node-selected]');
    const box = row.querySelector('[data-node-picker]');
    const query = row.querySelector('[data-node-search]');
    const results = row.querySelector('[data-node-results]');
    const more = row.querySelector('[data-node-more]');
    const choose = row.querySelector('[data-node-open]');
    const operator = row.querySelector('[data-operator]');
    const labels = new Map();
    let values = rule.value_type === 'node' && Array.isArray(rule.values) ? rule.values.map(String) : [];
    let cursor = '';
    let requestId = 0;
    let timer;

    function single() { return ['=', '!='].includes(operator.value); }

    function renderSelected() {
        selected.replaceChildren();
        choose.textContent = single() ? 'Выбрать узел' : 'Добавить узел';
        choose.disabled = !(source.value && cls.value);
        if (!values.length) selected.textContent = 'Узлы не выбраны';
        values.forEach(uid => {
            const chip = document.createElement('span');
            chip.className = 'badge rounded-pill text-bg-light border text-dark d-inline-flex align-items-center gap-2 me-1 mb-1';
            chip.textContent = labels.get(uid) || uid;
            chip.title = uid;
            const remove = document.createElement('button');
            remove.type = 'button';
            remove.className = 'btn-close';
            remove.setAttribute('aria-label', 'Убрать выбранный узел');
            remove.addEventListener('click', () => {
                values = values.filter(value => value !== uid);
                renderSelected();
            });
            chip.append(remove);
            selected.append(chip);
        });
    }

    function fillClasses(value) {
        const cfg = classCatalog.find(cfg => cfg.uid === source.value);
        fillOptions(cls, 'Класс ссылки', (cfg?.classes || []).map(cls => [cls.name, cls.label || cls.name]), value);
    }

    async function fetchOptions(params) {
        const args = new URLSearchParams({config_uid: source.value, class_name: cls.value, ...params});
        const response = await fetch(`${nodeOptionsUrl}?${args}`);
        if (!response.ok) throw new Error('Не удалось загрузить узлы.');
        return response.json();
    }

    async function resolveLabels() {
        if (!values.length || !source.value || !cls.value) return;
        try {
            const data = await fetchOptions({ids: values.join(',')});
            data.items.forEach(node => labels.set(node.uid, node.text || node.uid));
            renderSelected();
        } catch {
            // The stored IDs remain visible if their labels are unavailable.
        }
    }

    async function load(append = false) {
        if (!(source.value && cls.value)) return;
        const key = ++requestId;
        more.hidden = true;
        if (!append) {
            cursor = '';
            results.textContent = 'Загрузка…';
        }
        try {
            const data = await fetchOptions({q: query.value, cursor});
            if (key !== requestId) return;
            if (!append) results.replaceChildren();
            data.items.forEach(node => {
                labels.set(node.uid, node.text || node.uid);
                const button = document.createElement('button');
                button.type = 'button';
                button.className = 'list-group-item list-group-item-action';
                button.textContent = node.text || node.uid;
                button.title = node.uid;
                button.addEventListener('click', () => {
                    values = single() ? [node.uid] : [...new Set([...values, node.uid])];
                    renderSelected();
                    if (single()) box.hidden = true;
                });
                results.append(button);
            });
            if (!results.childNodes.length) results.textContent = data.has_more ? 'На этой странице совпадений нет.' : 'Узлы не найдены.';
            cursor = data.next_cursor || '';
            more.hidden = !data.has_more;
        } catch (error) {
            if (key === requestId) results.textContent = error.message;
        }
    }

    function syncSource(cfg, className) {
        const configs = classCatalog.map(cfg => [cfg.uid, cfg.name]);
        fillOptions(source, 'Конфигурация ссылки', configs, cfg);
        fillClasses(className);
        renderSelected();
    }

    function inferSource(reset = false) {
        const [first, second] = String(getField()?.ref_class || '').split('$');
        const [savedCfg, savedCls] = String(values.find(uid => uid.split('$').length >= 3) || '').split('$');
        const cfg = (!reset && rule.ref_config_uid) || savedCfg || (second ? first : getConfigUid());
        const className = (!reset && rule.ref_class_name) || savedCls || second || first;
        syncSource(cfg, className);
        resolveLabels();
    }

    function resetSelection() {
        requestId++;
        values = [];
        box.hidden = true;
        renderSelected();
    }

    source.addEventListener('change', () => { fillClasses(''); resetSelection(); });
    cls.addEventListener('change', resetSelection);
    operator.addEventListener('change', () => {
        if (single()) values = values.slice(0, 1);
        renderSelected();
    });
    choose.addEventListener('click', () => {
        box.hidden = !box.hidden;
        if (!box.hidden) { query.value = ''; query.focus(); load(); }
    });
    query.addEventListener('input', () => {
        clearTimeout(timer);
        timer = setTimeout(() => load(), 250);
    });
    more.addEventListener('click', () => load(true));
    if (single()) values = values.slice(0, 1);
    inferSource();
    return {
        reset() { resetSelection(); inferSource(true); },
        rule() { return {values, ref_config_uid: source.value, ref_class_name: cls.value}; },
    };
}

document.querySelectorAll('form[data-rule]').forEach((form, index) => {
    const rows = form.querySelector('tbody');
    const formError = form.querySelector('[data-error]');
    const conditions = form.querySelector('[data-conditions]');
    const python = form.querySelector('[data-python]');
    const config = form.querySelector('[data-config-picker]');
    const classes = form.querySelector('[data-class-picker]');
    const fieldOptions = document.createElement('datalist');
    fieldOptions.id = `exchange-fields-${index}`;
    form.append(fieldOptions);
    const nodePickers = new WeakMap();

    function currentFields() {
        const cfg = classCatalog.find(cfg => cfg.uid === form.elements.cfg.value);
        return cfg?.classes.find(cls => cls.name === form.elements.cls.value)?.fields || [];
    }

    function refreshFields() {
        fieldOptions.replaceChildren(...currentFields().map(field => new Option(field.caption, field.name)));
    }

    if (config && classes) {
        const groups = Array.from(classes.querySelectorAll('optgroup'));
        function filterClasses(selected = '') {
            groups.forEach(group => group.remove());
            const group = groups.find(group => group.dataset.config === config.value);
            if (group) classes.append(group);
            classes.disabled = !group;
            classes.value = '';
            if (group && Array.from(group.children).some(option => option.value === selected)) {
                classes.value = selected;
            }
        }
        filterClasses(classes.value);
        config.addEventListener('change', () => filterClasses());
    }
    form.elements.cfg.addEventListener('change', refreshFields);
    form.elements.cls.addEventListener('change', refreshFields);
    refreshFields();

    function showMode() {
        const sending = form.elements.outgoing.checked;
        form.querySelector('[data-registration-mode]').hidden = !sending;
        conditions.hidden = !sending || form.elements.mode.value === 'all';
        python.hidden = !sending || form.elements.mode.value !== 'python';
    }

    function addRow(rule = {}) {
        const row = document.querySelector('#condition-row').content.firstElementChild.cloneNode(true);
        const fieldInput = row.querySelector('[data-field]');
        const type = row.querySelector('[data-type]');
        const values = row.querySelector('[data-values]');
        const nodeControls = row.querySelector('[data-node-controls]');
        const fieldMeta = () => currentFields().find(field => field.name === fieldInput.value.trim());
        fieldInput.setAttribute('list', fieldOptions.id);
        fieldInput.value = rule.field || '';
        row.querySelector('[data-operator]').value = rule.op || 'in';
        type.value = rule.value_type || 'string';
        values.value = Array.isArray(rule.values) ? rule.values.join('\n') : '';
        row.querySelector('[data-remove]').addEventListener('click', () => row.remove());
        const picker = configureNodePicker(row, rule, fieldMeta, () => form.elements.cfg.value);
        nodePickers.set(row, picker);
        function showType() {
            values.hidden = type.value === 'node';
            nodeControls.hidden = type.value !== 'node';
        }
        type.addEventListener('change', () => { if (type.value === 'node') picker.reset(); showType(); });
        fieldInput.addEventListener('change', () => {
            const field = fieldMeta();
            if (field && Array.from(type.options).some(option => option.value === field.type)) type.value = field.type;
            if (type.value === 'node') picker.reset();
            showType();
        });
        showType();
        rows.append(row);
    }

    function saveRules() {
        if (form.elements.mode.value === 'all') {
            form.elements.rules.value = '[]';
            return;
        }
        const rules = Array.from(rows.rows, row => {
            const value_type = row.querySelector('[data-type]').value;
            const valueSource = value_type === 'node' ? nodePickers.get(row).rule() : {
                values: row.querySelector('[data-values]').value.split('\n').map(value => value.trim()),
            };
            return {field: row.querySelector('[data-field]').value.trim(), op: row.querySelector('[data-operator]').value,
                value_type, ...valueSource};
        });
        if (rules.some(rule => !rule.field)) {
            throw new Error('Укажите поле в каждом условии.');
        }
        form.elements.rules.value = JSON.stringify(rules);
    }

    function report(error) {
        formError.textContent = error.message;
        formError.hidden = false;
    }

    JSON.parse(form.elements.rules.value).forEach(addRow);
    showMode();
    form.elements.mode.addEventListener('change', showMode);
    form.elements.outgoing.addEventListener('change', showMode);
    form.querySelector('[data-add]').addEventListener('click', () => addRow());
    form.querySelector('[data-clear-handler]').addEventListener('click', () => {
        form.elements.handler.value = '';
        form.elements.mode.value = rows.rows.length ? 'table' : 'all';
        form.elements.handler.dispatchEvent(new Event('input'));
        showMode();
    });
    form.addEventListener('submit', event => {
        try {
            saveRules();
        } catch (error) {
            event.preventDefault();
            report(error);
        }
    });
    form.querySelector('[data-generate]').addEventListener('click', async () => {
        formError.hidden = true;
        try {
            saveRules();
            const body = new FormData(form);
            body.set('action', 'generate');
            const response = await fetch(window.location.pathname, {method: 'POST', body});
            const result = await response.json();
            if (!response.ok) throw new Error(result.error || 'Не удалось сформировать обработчик.');
            form.elements.handler.value = result.handler;
            form.elements.handler.dispatchEvent(new Event('input'));
        } catch (error) {
            report(error);
        }
    });
});

const queue = document.querySelector('[data-status-url]');
if (queue) {
    const queueRows = Array.from(queue.querySelectorAll('[data-queue-cfg]'));
    const peerRows = Array.from(document.querySelectorAll('[data-peer-status]'));
    async function refreshStatus() {
        try {
            if (document.hidden) return;
            const response = await fetch(queue.dataset.statusUrl, {cache: 'no-store'});
            if (!response.ok) return;
            const {queues, peers} = await response.json();
            queueRows.forEach(row => {
                const item = queues.find(item => item.cfg === row.dataset.queueCfg && item.cls === row.dataset.queueClass);
                if (!item) return;
                row.querySelector('[data-waiting]').textContent = item.waiting;
                row.querySelector('[data-outgoing]').textContent = item.outgoing;
                row.querySelector('[data-conflicts]').textContent = item.open_conflicts;
                row.querySelector('[data-scheduled]').hidden = !item.scheduled;
                row.querySelector('[data-queue-errors]').textContent = item.errors.join(' · ');
            });
            peerRows.forEach(row => {
                const peer = peers.find(peer => peer.id === row.dataset.peerStatus);
                if (!peer) return;
                const delivery = row.querySelector('[data-last-delivery]');
                delivery.hidden = !peer.last_ok;
                row.querySelector('[data-no-delivery]').hidden = Boolean(peer.last_ok);
                if (peer.last_ok) showTime(delivery.querySelector('time'), peer.last_ok);
                const error = row.querySelector('[data-peer-error]');
                error.textContent = peer.last_error;
                error.hidden = !peer.last_error;
            });
        } catch {
            // Keep the most recent status if this refresh did not succeed.
        } finally {
            window.setTimeout(refreshStatus, 5000);
        }
    }
    window.setTimeout(refreshStatus, 5000);
}
