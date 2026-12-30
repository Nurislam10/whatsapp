"""Web pages of the gateway: the panel (numbers, QR) and the public connect page.

Both pages are static HTML with a little JavaScript. They hold no data of
their own: the panel calls the gateway's /v1 API with the key the user types
(kept only in this browser tab), the connect page calls /connect/<id>/... with
the secret link's token. Interface text is in Kazakh.
"""

PAGE_HEADERS = {
    "Content-Security-Policy": "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                               "img-src 'self' blob: data:; connect-src 'self'; base-uri 'none'; "
                               "form-action 'none'; frame-ancestors 'none'",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
}

_STYLE = """
:root{--bg:#f4f5f7;--card:#fff;--text:#1d2129;--muted:#6b7280;--line:#e5e7eb;--ok:#15803d;--warn:#b45309;
--bad:#b91c1c;--accent:#2563eb}
@media (prefers-color-scheme:dark){:root{--bg:#111318;--card:#1b1e25;--text:#e8eaed;--muted:#9aa0a6;
--line:#2c313a;--ok:#4ade80;--warn:#fbbf24;--bad:#f87171;--accent:#60a5fa}}
*{box-sizing:border-box}body{margin:0;font:15px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;
background:var(--bg);color:var(--text)}main{max-width:960px;margin:0 auto;padding:24px 16px}
h1{font-size:22px;margin:0 0 4px}h2{font-size:17px;margin:0}p.sub{color:var(--muted);margin:0 0 20px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px;margin-bottom:12px}
.row{display:flex;gap:12px;align-items:center;flex-wrap:wrap}.grow{flex:1;min-width:200px}
.muted{color:var(--muted);font-size:13px}.badge{display:inline-block;padding:2px 10px;border-radius:999px;
font-size:12px;font-weight:600;border:1px solid currentColor}.ok{color:var(--ok)}.warn{color:var(--warn)}
.bad{color:var(--bad)}.tag{font-size:11px;color:var(--muted);border:1px solid var(--line);border-radius:6px;
padding:1px 6px;margin-left:6px}button{font:inherit;padding:8px 14px;border-radius:8px;border:1px solid var(--line);
background:var(--card);color:var(--text);cursor:pointer}button.primary{background:var(--accent);
border-color:var(--accent);color:#fff}button.danger{color:var(--bad)}button:disabled{opacity:.5;cursor:default}
input[type=text],input[type=password]{font:inherit;padding:8px 10px;border-radius:8px;border:1px solid var(--line);
background:var(--bg);color:var(--text);min-width:240px}.qr{background:#fff;padding:12px;border-radius:12px;
display:inline-block}.qr img{display:block;width:264px;height:264px;image-rendering:pixelated}
.steps{margin:8px 0 0 18px;padding:0;color:var(--muted);font-size:13px}.err{color:var(--bad);font-size:13px}
.hidden{display:none}
"""

_COMMON_JS = r"""
const STATES = {
  connected:        ['Қосулы', 'ok'],
  needs_qr:         ['QR сканерлеу керек', 'warn'],
  qr_timeout:       ['QR уақыты бітті', 'bad'],
  passkey_confirm:  ['Растау керек', 'warn'],
  passkey_request:  ['Телефонда passkey сұралды', 'warn'],
  paired:           ['Қосылып жатыр', 'warn'],
  connecting:       ['Қосылып жатыр', 'warn'],
  disconnected:     ['Байланыс үзілді, қайта қосылып жатыр', 'warn'],
  keepalive_timeout:['Байланыс әлсіз', 'warn'],
  logged_out:       ['Телефонда шығарылды — жаңа QR керек', 'bad'],
  pair_error:       ['Қосу сәтсіз', 'bad'],
  connect_failure:  ['Қосылмады', 'bad'],
  stream_replaced:  ['Нөмір басқа жерде ашылды', 'bad'],
  temporary_ban:    ['WhatsApp уақытша бұғаттады', 'bad'],
  client_outdated:  ['Bridge жаңарту керек', 'bad'],
  bridge_down:      ['Сервис жауап бермейді', 'bad'],
};
function stateLabel(s){ return STATES[s] || [s || 'белгісіз', 'warn']; }
function el(tag, attrs, ...kids){
  const e = document.createElement(tag);
  for (const [k,v] of Object.entries(attrs||{})) {
    if (k === 'class') e.className = v; else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (v !== null && v !== undefined && v !== false) e.setAttribute(k, v === true ? '' : v);
  }
  for (const k of kids) if (k !== null && k !== undefined) e.append(k.nodeType ? k : document.createTextNode(String(k)));
  return e;
}
function badge(state){ const [t,c] = stateLabel(state); return el('span', {class:'badge '+c}, t); }
function phoneText(p){ return p ? '+' + p : ''; }
const STEPS = ['Телефонда WhatsApp-ты ашыңыз',
  'Настройки → Связанные устройства → Привязка устройства',
  'Осы QR кодты телефонмен сканерлеңіз'];
function steps(){ return el('ol', {class:'steps'}, ...STEPS.map(s => el('li', {}, s))); }
"""

PANEL_HTML = """<!doctype html>
<html lang="kk"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>WhatsApp нөмірлері</title><style>""" + _STYLE + """</style></head>
<body><main>
<h1>WhatsApp нөмірлері</h1>
<p class="sub">Нөмір қосу, QR сканерлеу және статусты бақылау.</p>

<section id="login" class="card hidden">
  <h2>Кіру</h2>
  <p class="muted">Gateway-дің admin кілтін енгізіңіз. Кілт тек осы браузер қойындысында сақталады.</p>
  <div class="row"><input id="key" type="password" autocomplete="off" placeholder="wag_...">
  <button class="primary" id="loginBtn">Кіру</button></div>
  <p class="err" id="loginErr"></p>
</section>

<section id="app" class="hidden">
  <div class="card">
    <div class="row">
      <input id="newName" type="text" maxlength="60" placeholder="Нөмір атауы, мысалы: Тест нөмір">
      <button class="primary" id="addBtn">+ Нөмір қосу</button>
      <span class="grow"></span>
      <button id="logoutBtn">Шығу</button>
    </div>
    <p class="muted">Жаңа нөмірді қоспас бұрын: жаңа SIM болса, бір апта жай қолданып «қыздырыңыз»;
    бір нөмірді тек бір сервиске қосыңыз; WhatsApp Web-ті сол нөмірмен қатар ашпаңыз.</p>
    <p class="err" id="appErr"></p>
  </div>
  <div id="list"></div>
</section>
</main>
<script>""" + _COMMON_JS + r"""
let KEY = sessionStorage.getItem('wag_key') || '';
const qrUrls = {};
async function api(method, path, body){
  const r = await fetch(path, {method, headers: {'X-Api-Key': KEY, 'Content-Type': 'application/json'},
                               body: body ? JSON.stringify(body) : undefined});
  if (r.status === 401) { showLogin('Кілт дұрыс емес'); throw new Error('401'); }
  const ct = r.headers.get('Content-Type') || '';
  const data = ct.includes('json') ? await r.json() : await r.blob();
  if (!r.ok) throw new Error((data.error && data.error.message) || ('HTTP ' + r.status));
  return data;
}
function showLogin(msg){
  document.getElementById('login').classList.remove('hidden');
  document.getElementById('app').classList.add('hidden');
  document.getElementById('loginErr').textContent = msg || '';
}
function showApp(){
  document.getElementById('login').classList.add('hidden');
  document.getElementById('app').classList.remove('hidden');
}
async function loadQr(c, img){
  try {
    const blob = await api('GET', '/v1/connections/' + encodeURIComponent(c.connection_id) + '/qr.png');
    if (qrUrls[c.connection_id]) URL.revokeObjectURL(qrUrls[c.connection_id]);
    qrUrls[c.connection_id] = URL.createObjectURL(blob);
    img.src = qrUrls[c.connection_id];
  } catch (e) { img.alt = 'QR жүктелмеді'; }
}
async function act(fn){
  const err = document.getElementById('appErr'); err.textContent = '';
  try { await fn(); } catch (e) { if (e.message !== '401') err.textContent = e.message; }
  refresh();
}
function card(c){
  const id = encodeURIComponent(c.connection_id);
  const head = el('div', {class:'row'},
    el('div', {class:'grow'},
      el('h2', {}, c.name || c.connection_id, c.private ? el('span', {class:'tag'}, 'жеке, CRM-ге жіберілмейді') : null),
      el('div', {class:'muted'}, [phoneText(c.phone), c.push_name, c.connection_id].filter(Boolean).join(' · '))),
    badge(c.state));
  const box = el('div', {class:'card'}, head);
  if (c.state_detail && c.state !== 'connected') box.append(el('p', {class:'muted'}, c.state_detail));
  if (c.kind === 'session') {
    const btns = el('div', {class:'row'});
    if (c.qr_available) {
      const img = el('img', {alt:'QR'});
      box.append(el('div', {class:'row'}, el('div', {class:'qr'}, img), el('div', {class:'grow'}, steps(),
        el('p', {class:'muted'}, 'QR өздігінен жаңарады.'))));
      loadQr(c, img);
    }
    if (['qr_timeout','pair_error','logged_out','connect_failure','disconnected','bridge_down'].includes(c.state))
      btns.append(el('button', {class:'primary', onclick: () => act(() => api('POST', '/v1/connections/'+id+'/qr'))},
        c.logged_in ? 'Қайта қосу' : 'Жаңа QR'));
    if (c.state === 'passkey_confirm')
      btns.append(el('button', {class:'primary', onclick: () => act(() => api('POST', '/v1/connections/'+id+'/passkey-confirm'))},
        'Кіруді растау'));
    if (c.connect_url)
      btns.append(el('button', {onclick: () => navigator.clipboard.writeText(c.connect_url).then(
        () => alert('Сілтеме көшірілді. Оны тек нөмір иесіне жіберіңіз: ол кабинетсіз QR сканерлей алады.'))},
        'QR сілтемесін көшіру'));
    const confirmBox = el('input', {type:'checkbox'});
    const del = el('button', {class:'danger', disabled:true, onclick: () => act(async () => {
      await api('DELETE', '/v1/connections/'+id, {confirm: true}); })}, 'Өшіру');
    confirmBox.addEventListener('change', () => { del.disabled = !confirmBox.checked; });
    btns.append(el('span', {class:'grow'}),
      el('label', {class:'muted'}, confirmBox, ' Нөмір WhatsApp-тан шығарылатынын түсінемін'), del);
    box.append(btns);
  }
  return box;
}
let busy = false;
async function refresh(){
  if (!KEY || busy) return;
  busy = true;
  try {
    const list = await api('GET', '/v1/connections');
    showApp();
    const root = document.getElementById('list');
    root.replaceChildren(...list.map(card));
  } catch (e) {
    if (e.message !== '401') document.getElementById('appErr').textContent = e.message;
  } finally { busy = false; }
}
document.getElementById('loginBtn').onclick = () => {
  KEY = document.getElementById('key').value.trim();
  sessionStorage.setItem('wag_key', KEY); refresh();
};
document.getElementById('logoutBtn').onclick = () => { KEY = ''; sessionStorage.removeItem('wag_key'); showLogin(); };
document.getElementById('addBtn').onclick = () => act(async () => {
  const name = document.getElementById('newName').value.trim();
  if (!name) throw new Error('Нөмір атауын жазыңыз');
  await api('POST', '/v1/connections', {name});
  document.getElementById('newName').value = '';
});
if (KEY) refresh(); else showLogin();
setInterval(refresh, 3000);
</script></body></html>
"""

CONNECT_HTML = """<!doctype html>
<html lang="kk"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>WhatsApp нөмірін қосу</title><style>""" + _STYLE + """</style></head>
<body><main>
<h1>WhatsApp нөмірін қосу</h1>
<p class="sub" id="name"></p>
<div class="card" id="box"><p class="muted">Жүктеліп жатыр…</p></div>
</main>
<script>""" + _COMMON_JS + r"""
const parts = location.pathname.split('/');
const ID = parts[2];
const T = new URLSearchParams(location.search).get('t') || '';
const base = '/connect/' + encodeURIComponent(ID);
let qrUrl = null, busy = false;
async function call(method, path){
  const r = await fetch(base + path + '?t=' + encodeURIComponent(T), {method});
  if (!r.ok) throw new Error(r.status === 403 ? 'Сілтеме жарамсыз' : 'HTTP ' + r.status);
  return (r.headers.get('Content-Type') || '').includes('json') ? r.json() : r.blob();
}
async function refresh(){
  if (busy) return; busy = true;
  const box = document.getElementById('box');
  try {
    const c = await call('GET', '/state');
    document.getElementById('name').textContent = c.name || '';
    const kids = [el('div', {class:'row'}, el('span', {class:'grow'}, phoneText(c.phone)), badge(c.state))];
    if (c.state === 'connected') {
      kids.push(el('p', {class:'ok'}, 'Нөмір қосылды. Бұл бетті жабуға болады.'));
    } else if (c.qr_available) {
      const img = el('img', {alt:'QR'});
      kids.push(el('div', {class:'row'}, el('div', {class:'qr'}, img), el('div', {class:'grow'}, steps())));
      const blob = await call('GET', '/qr.png');
      if (qrUrl) URL.revokeObjectURL(qrUrl);
      qrUrl = URL.createObjectURL(blob); img.src = qrUrl;
    } else if (c.state === 'passkey_confirm') {
      kids.push(el('button', {class:'primary', onclick: () => call('POST', '/passkey-confirm').then(refresh)}, 'Кіруді растау'));
    } else if (['qr_timeout','pair_error','logged_out'].includes(c.state)) {
      kids.push(el('button', {class:'primary', onclick: () => call('POST', '/qr').then(refresh)}, 'Жаңа QR алу'));
    }
    box.replaceChildren(...kids);
  } catch (e) {
    box.replaceChildren(el('p', {class:'err'}, e.message));
  } finally { busy = false; }
}
refresh(); setInterval(refresh, 3000);
</script></body></html>
"""
