const el = id => document.getElementById(id);
async function request(path, data) {
  const response = await fetch(path, data === undefined ? {} : {
    method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(data)
  });
  const body = await response.json();
  if (!response.ok) throw new Error([body.error, body.node].filter(Boolean).join(' · ') || 'Request failed');
  return body;
}
function element(tag, text, cls) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (cls) node.className = cls;
  return node;
}
let target = null, busy = false, latest = 0;
async function refresh() {
  const version = ++latest;
  try {
    const data = await request('/api/cluster');
    if (version !== latest) return;
    const count = data.nodes.length;
    if (target === count) target = null;
    el('mode').textContent = data.mode;
    el('nodes').textContent = count;
    el('keys').textContent = data.nodes.reduce((n, node) => n + node.keys.length, 0);
    el('moved').textContent = data.moved;
    el('capacity').textContent = data.capacity + ' keys / node';
    el('add').disabled = busy || target !== null || count >= data.maxNodes;
    el('remove').disabled = busy || target !== null || count <= 1;
    el('status').textContent = target === null ? '' : 'Waiting for ' + target + ' ready nodes…';
    el('distribution').replaceChildren(...data.nodes.map(({name, keys}) => {
      const row = element('div', undefined, 'node');
      const head = element('div', undefined, 'nodehead');
      head.append(element('b', name), element('small', keys.length + ' keys'));
      const bar = element('div', undefined, 'bar'), fill = element('i');
      fill.style.width = (100 * keys.length / data.capacity) + '%';
      bar.append(fill);
      const tags = element('div', undefined, 'tags');
      tags.append(...keys.map(k => element('span', k)));
      row.append(head, bar, tags);
      return row;
    }));
  } catch (e) {
    if (version !== latest) return;
    el('status').textContent = e.message;
    el('add').disabled = el('remove').disabled = true;
  }
}
el('form').onsubmit = async e => {
  e.preventDefault();
  const op = e.submitter?.value || 'put';
  try {
    const body = await request('/api/item', {op, key: el('key').value, value: el('value').value});
    el('result').textContent = op === 'get' ? body.node + ' → ' + JSON.stringify(body.value)
      : (op === 'put' ? 'Stored on ' : 'Deleted from ') + body.node;
  } catch (err) { el('result').textContent = err.message; }
  await refresh();
};
for (const action of ['add','remove']) el(action).onclick = async () => {
  busy = true;
  el('add').disabled = el('remove').disabled = true;
  try {
    const body = await request('/api/nodes/' + action, {});
    target = body.requested;
    // HPA may supersede a manual request.
    setTimeout(() => { if (target === body.requested) { target = null; refresh(); } }, 30000);
  } catch (e) { el('result').textContent = e.message; }
  busy = false;
  await refresh();
};
refresh();
setInterval(refresh, 3000);
