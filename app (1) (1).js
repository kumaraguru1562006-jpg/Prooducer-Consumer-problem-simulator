/**
 * app.js — Frontend logic for Producer-Consumer Simulator
 *
 * Connects to the Flask-SocketIO backend via WebSocket.
 * Falls back to local simulation if backend is unavailable.
 */

// ─── WebSocket Connection ────────────────────────────────────────
let socket = null;
let backendAvailable = false;
let BUF_SIZE = 6;
let startTime = null;
let elapsed = 0;
let elapsedTimer = null;

// Local state mirrors (used for UI rendering)
let localBuffer = [];
let localSemEmpty = 6, localSemFull = 0, localMutex = 1;
let localStats = { produced: 0, consumed: 0, waiting: 0, in_buffer: 0 };
let localThreads = { producers: [], consumers: [] };
let running = false;

// ─── Fallback local simulation state ────────────────────────────
let simRunning = false;
let semEmpty, semFull, mutexVal;
let simBuffer = [], head = 0, tail = 0, simCount = 0;
let producers = [], consumers = [];
let simStats = { produced: 0, consumed: 0, waiting: 0 };
let itemCounter = 1;

function initSocket() {
  try {
    socket = io('http://localhost:5000', { timeout: 3000, reconnectionAttempts: 3 });

    socket.on('connect', () => {
      backendAvailable = true;
      document.getElementById('conn-pill').textContent = '● Backend Connected';
      document.getElementById('conn-pill').style.color = 'var(--green)';
      addLog('system', 'WS', 'Connected to Python backend — using real threads!');
    });

    socket.on('connect_error', () => {
      backendAvailable = false;
      document.getElementById('conn-pill').textContent = '● Local Mode';
      document.getElementById('conn-pill').style.color = 'var(--amber)';
      addLog('system', 'SYS', 'Backend not found — running in local JS simulation mode.');
    });

    socket.on('state_update', (data) => {
      applyServerState(data);
    });

    socket.on('log_event', (data) => {
      addLog(data.type, data.thread, data.msg);
    });

  } catch (e) {
    document.getElementById('conn-pill').textContent = '● Local Mode';
    document.getElementById('conn-pill').style.color = 'var(--amber)';
  }
}

function applyServerState(state) {
  // Buffer
  BUF_SIZE = state.buffer_size;
  renderBuffer(state.buffer, state.head, state.tail, state.count, state.flash_slot, state.flash_type);

  // Semaphores
  updateSemDisplay(state.sem_empty, state.sem_full, state.mutex, BUF_SIZE);

  // Stats
  document.getElementById('stat-produced').textContent = state.produced;
  document.getElementById('stat-consumed').textContent = state.consumed;
  document.getElementById('stat-waiting').textContent = state.waiting;
  document.getElementById('stat-inbuf').textContent = state.count;

  // Mutex lock display
  setLockDisplay(state.mutex === 0, state.mutex_holder || 'Available');

  // Threads
  renderServerThreads(state.producers, state.consumers);
}

function renderServerThreads(prods, cons) {
  const grid = document.getElementById('threads-grid');
  grid.innerHTML = '';
  prods.forEach((t, i) => grid.innerHTML += threadCardHTML('producer', i, t));
  cons.forEach((t, i)  => grid.innerHTML += threadCardHTML('consumer', i, t));
}

function threadCardHTML(type, i, t) {
  const label = type === 'producer' ? `Producer ${i+1}` : `Consumer ${i+1}`;
  const stateClass = t.state === 'running' ? 'state-running' : t.state === 'waiting' ? 'state-waiting' : 'state-sleeping';
  const stateLabel = t.state === 'running' ? 'Running' : t.state === 'waiting' ? 'Waiting' : 'Idle';
  const cardExtra = t.state === 'waiting' ? ' waiting' : (t.state === 'running' ? (type === 'producer' ? ' active-producer' : ' active-consumer') : '');
  return `<div class="thread-card ${type}${cardExtra}">
    <div class="thread-header">
      <div class="thread-dot"></div>
      <span class="thread-name">${label}</span>
      <span class="thread-state ${stateClass}">${stateLabel}</span>
    </div>
    <div class="thread-progress"><div class="thread-progress-fill" style="width:${t.progress||0}%"></div></div>
    <div class="thread-count">Items: ${t.items||0}</div>
  </div>`;
}

// ─── Simulation Controls ─────────────────────────────────────────
function startSim() {
  if (running || simRunning) return;

  const config = {
    buffer_size: +document.getElementById('buf-size').value,
    n_producers:  +document.getElementById('prod-count').textContent,
    n_consumers:  +document.getElementById('cons-count').textContent,
    prod_speed:   +document.getElementById('prod-speed').value,
    cons_speed:   +document.getElementById('cons-speed').value,
  };

  startTime = Date.now();
  elapsed = 0;
  elapsedTimer = setInterval(() => {
    elapsed = (Date.now() - startTime) / 1000;
    document.getElementById('elapsed-pill').textContent = elapsed.toFixed(1) + 's';
  }, 100);

  document.getElementById('btn-start').disabled = true;
  document.getElementById('btn-stop').disabled = false;
  document.getElementById('status-dot').classList.remove('paused');
  document.getElementById('status-pill').textContent = 'Running';
  document.getElementById('status-pill').className = 'status-pill running';

  if (backendAvailable && socket) {
    socket.emit('start_simulation', config);
  } else {
    startLocalSim(config);
  }
}

function stopSim() {
  clearInterval(elapsedTimer);
  document.getElementById('btn-start').disabled = false;
  document.getElementById('btn-stop').disabled = true;
  document.getElementById('status-dot').classList.add('paused');
  document.getElementById('status-pill').textContent = 'Stopped';
  document.getElementById('status-pill').className = 'status-pill stopped';

  if (backendAvailable && socket) {
    socket.emit('stop_simulation');
  } else {
    stopLocalSim();
  }
}

function resetSim() {
  stopSim();
  BUF_SIZE = +document.getElementById('buf-size').value;
  buildBuffer(BUF_SIZE);
  buildLocalThreadCards();
  updateSemDisplay(BUF_SIZE, 0, 1, BUF_SIZE);
  ['stat-produced','stat-consumed','stat-waiting','stat-inbuf'].forEach(id => document.getElementById(id).textContent = '0');
  setLockDisplay(false, 'Available for any thread');
  document.getElementById('elapsed-pill').textContent = '0.0s';

  if (backendAvailable && socket) socket.emit('reset_simulation');

  const scroll = document.getElementById('log-scroll');
  scroll.innerHTML = '';
  addLog('system', 'SYS', 'Simulator reset. Ready to start.');
}

function adjustCount(type, delta) {
  if (simRunning || running) return;
  const el = document.getElementById(type === 'prod' ? 'prod-count' : 'cons-count');
  const v = Math.max(1, Math.min(4, +el.textContent + delta));
  el.textContent = v;
}

// ─── Buffer rendering ────────────────────────────────────────────
function buildBuffer(size) {
  const track = document.getElementById('buffer-track');
  track.innerHTML = '';
  for (let i = 0; i < size; i++) {
    const slot = document.createElement('div');
    slot.className = 'buf-slot empty';
    slot.id = `slot-${i}`;
    slot.innerHTML = `<span class="slot-idx">[${i}]</span><span class="slot-val">—</span>`;
    track.appendChild(slot);
  }
  document.getElementById('buf-meta').textContent = `0 / ${size} slots used`;
  document.getElementById('ptr-head').textContent = '0';
  document.getElementById('ptr-tail').textContent = '0';
}

function renderBuffer(buf, h, t, cnt, flashIdx, flashType) {
  const size = buf.length;
  for (let i = 0; i < size; i++) {
    const slot = document.getElementById(`slot-${i}`);
    if (!slot) continue;
    if (buf[i] !== null) {
      slot.className = 'buf-slot filled' + (i === flashIdx ? (flashType === 'add' ? ' flash-add' : ' flash-rem') : '');
      slot.innerHTML = `<span class="slot-idx">[${i}]</span><span class="slot-val">${buf[i]}</span>`;
    } else {
      slot.className = 'buf-slot empty';
      slot.innerHTML = `<span class="slot-idx">[${i}]</span><span class="slot-val">—</span>`;
    }
  }
  document.getElementById('buf-meta').textContent = `${cnt} / ${size} slots used`;
  document.getElementById('ptr-head').textContent = h;
  document.getElementById('ptr-tail').textContent = t;
  document.getElementById('stat-inbuf').textContent = cnt;
}

function flashSlot(idx, cls) {
  const slot = document.getElementById(`slot-${idx}`);
  if (!slot) return;
  slot.classList.remove('flash-add', 'flash-rem');
  void slot.offsetWidth;
  slot.classList.add(cls);
  setTimeout(() => slot.classList.remove(cls), 500);
}

// ─── Semaphore + Mutex Display ───────────────────────────────────
function updateSemDisplay(semE, semF, mut, bufSize) {
  document.getElementById('sem-empty-val').textContent = semE;
  document.getElementById('sem-full-val').textContent = semF;
  document.getElementById('mutex-val').textContent = mut;
  document.getElementById('sem-empty-bar').style.width = (semE / bufSize * 100) + '%';
  document.getElementById('sem-full-bar').style.width  = (semF / bufSize * 100) + '%';
  document.getElementById('mutex-bar').style.width = (mut * 100) + '%';
}

function setLockDisplay(locked, holder) {
  document.getElementById('lock-icon').textContent = locked ? '🔒' : '🔓';
  document.getElementById('lock-status').textContent = locked ? 'Locked' : 'Unlocked';
  document.getElementById('lock-status').style.color = locked ? 'var(--red)' : 'var(--green)';
  document.getElementById('lock-holder').textContent = holder;
}

// ─── Logging ─────────────────────────────────────────────────────
const tagMap   = { produce:'tag-produce', consume:'tag-consume', wait:'tag-wait', system:'tag-system', mutex:'tag-mutex' };
const labelMap = { produce:'PRODUCE', consume:'CONSUME', wait:'WAIT', system:'SYSTEM', mutex:'MUTEX' };

function addLog(type, thread, msg) {
  const scroll = document.getElementById('log-scroll');
  const mm = Math.floor(elapsed / 60).toString().padStart(2, '0');
  const ss = (elapsed % 60).toFixed(1).padStart(4, '0');
  const div = document.createElement('div');
  div.className = 'log-entry';
  div.innerHTML = `<span class="log-time">${mm}:${ss}</span>
    <span class="log-tag ${tagMap[type] || 'tag-system'}">${labelMap[type] || type.toUpperCase()}</span>
    <span class="log-msg"><span class="highlight">${thread}</span> — ${msg}</span>`;
  scroll.appendChild(div);
  while (scroll.children.length > 300) scroll.removeChild(scroll.firstChild);
  scroll.scrollTop = scroll.scrollHeight;
}

// ─── Tab switching ────────────────────────────────────────────────
function switchTab(name, btn) {
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.querySelectorAll('.tab-content').forEach(t => t.classList.remove('active'));
  btn.classList.add('active');
  document.getElementById('tab-' + name).classList.add('active');
}

// ─── LOCAL SIMULATION FALLBACK ────────────────────────────────────
// Used when Python backend is not running. Mirrors real semaphore logic.

function startLocalSim(cfg) {
  simRunning = true; running = true;
  BUF_SIZE = cfg.buffer_size;
  semEmpty = BUF_SIZE; semFull = 0; mutexVal = 1;
  simStats = { produced: 0, consumed: 0, waiting: 0 };
  itemCounter = 1; head = 0; tail = 0; simCount = 0;
  simBuffer = new Array(BUF_SIZE).fill(null);
  producers = []; consumers = [];

  buildBuffer(BUF_SIZE);
  buildLocalThreadCards(cfg.n_producers, cfg.n_consumers);
  updateSemDisplay(semEmpty, semFull, mutexVal, BUF_SIZE);

  addLog('system', 'SYS',
    `Started — buffer=${BUF_SIZE}, P=${cfg.n_producers}, C=${cfg.n_consumers}`);

  for (let i = 0; i < cfg.n_producers; i++) {
    setTimeout(() => localProducer(i, cfg.prod_speed), i * 200);
  }
  for (let i = 0; i < cfg.n_consumers; i++) {
    setTimeout(() => localConsumer(i, cfg.cons_speed), i * 250 + 120);
  }
}

function stopLocalSim() {
  simRunning = false; running = false;
  addLog('system', 'SYS',
    `Stopped. Produced: <span class="highlight">${simStats.produced}</span>, Consumed: <span class="highlight">${simStats.consumed}</span>`);
}

function delay(ms) { return new Promise(r => setTimeout(r, ms)); }

function localSemWait(name) {
  if (name === 'empty') { if (semEmpty > 0) { semEmpty--; syncSemUI(); return true; } return false; }
  if (name === 'full')  { if (semFull > 0)  { semFull--;  syncSemUI(); return true; } return false; }
  if (name === 'mutex') { if (mutexVal > 0) { mutexVal--; syncSemUI(); return true; } return false; }
}
function localSemSignal(name) {
  if (name === 'empty') { semEmpty++; syncSemUI(); }
  if (name === 'full')  { semFull++;  syncSemUI(); }
  if (name === 'mutex') { mutexVal++; syncSemUI(); }
}
function syncSemUI() { updateSemDisplay(semEmpty, semFull, mutexVal, BUF_SIZE); }

async function localProducer(id, speed) {
  const th = producers[id];
  while (simRunning) {
    th.state = 'running'; th.progress = 0; renderLocalThread('producer', id);
    addLog('produce', `P${id+1}`, `Producing item <span class="highlight">#${itemCounter}</span>…`);
    await animProg(th, id, 'producer', speed * 0.65);
    if (!simRunning) break;

    const val = itemCounter++;

    let waited = false;
    while (simRunning && !localSemWait('empty')) {
      if (!waited) {
        waited = true; th.state = 'waiting';
        simStats.waiting++; syncStats();
        renderLocalThread('producer', id);
        addLog('wait', `P${id+1}`, `Buffer FULL — blocking on <span class="highlight">sem_empty=0</span>`);
      }
      await delay(80);
    }
    if (!simRunning) break;
    if (waited) { simStats.waiting = Math.max(0, simStats.waiting - 1); syncStats(); }

    while (simRunning && !localSemWait('mutex')) {
      addLog('mutex', `P${id+1}`, `Waiting for <span class="highlight">mutex lock</span>…`);
      await delay(50);
    }
    if (!simRunning) { localSemSignal('empty'); break; }

    setLockDisplay(true, `P${id+1} holds mutex`);
    th.state = 'running'; renderLocalThread('producer', id);

    // Critical section
    simBuffer[tail] = val;
    flashSlot(tail, 'flash-add');
    tail = (tail + 1) % BUF_SIZE;
    simCount++;
    addLog('produce', `P${id+1}`,
      `Wrote <span class="highlight">${val}</span> → buffer[${(tail-1+BUF_SIZE)%BUF_SIZE}]`);
    updateLocalBufferUI();
    simStats.produced++; syncStats();

    localSemSignal('mutex');
    setLockDisplay(false, `Released by P${id+1}`);
    localSemSignal('full');
    addLog('produce', `P${id+1}`,
      `signal(sem_full) → <span class="highlight">sem_full=${semFull}</span> ✓`);

    th.items = (th.items || 0) + 1;
    await delay(speed * 0.35);
  }
  th.state = 'sleeping'; renderLocalThread('producer', id);
}

async function localConsumer(id, speed) {
  const th = consumers[id];
  while (simRunning) {
    th.state = 'running'; th.progress = 0; renderLocalThread('consumer', id);

    let waited = false;
    while (simRunning && !localSemWait('full')) {
      if (!waited) {
        waited = true; th.state = 'waiting';
        simStats.waiting++; syncStats();
        renderLocalThread('consumer', id);
        addLog('wait', `C${id+1}`, `Buffer EMPTY — blocking on <span class="highlight">sem_full=0</span>`);
      }
      await delay(80);
    }
    if (!simRunning) break;
    if (waited) { simStats.waiting = Math.max(0, simStats.waiting - 1); syncStats(); }

    while (simRunning && !localSemWait('mutex')) {
      addLog('mutex', `C${id+1}`, `Waiting for <span class="highlight">mutex lock</span>…`);
      await delay(50);
    }
    if (!simRunning) { localSemSignal('full'); break; }

    setLockDisplay(true, `C${id+1} holds mutex`);
    th.state = 'running'; renderLocalThread('consumer', id);

    const val = simBuffer[head];
    simBuffer[head] = null;
    flashSlot(head, 'flash-rem');
    head = (head + 1) % BUF_SIZE;
    simCount--;
    addLog('consume', `C${id+1}`,
      `Dequeued <span class="highlight">${val}</span> from buffer`);
    updateLocalBufferUI();
    simStats.consumed++; syncStats();

    localSemSignal('mutex');
    setLockDisplay(false, `Released by C${id+1}`);
    localSemSignal('empty');
    addLog('consume', `C${id+1}`,
      `signal(sem_empty) → <span class="highlight">sem_empty=${semEmpty}</span>`);

    await animProg(th, id, 'consumer', speed * 0.7);
    if (!simRunning) break;
    addLog('consume', `C${id+1}`,
      `Item <span class="highlight">${val}</span> consumed ✓`);

    th.items = (th.items || 0) + 1;
    await delay(speed * 0.3);
  }
  th.state = 'sleeping'; renderLocalThread('consumer', id);
}

async function animProg(thread, id, type, duration) {
  const steps = 20, stepMs = duration / steps;
  for (let i = 0; i <= steps && simRunning; i++) {
    thread.progress = (i / steps) * 100;
    renderLocalThread(type, id);
    await delay(stepMs);
  }
}

function updateLocalBufferUI() {
  for (let i = 0; i < BUF_SIZE; i++) {
    const slot = document.getElementById(`slot-${i}`);
    if (!slot) continue;
    if (simBuffer[i] !== null) {
      if (!slot.classList.contains('flash-add') && !slot.classList.contains('flash-rem')) {
        slot.className = 'buf-slot filled';
        slot.innerHTML = `<span class="slot-idx">[${i}]</span><span class="slot-val">${simBuffer[i]}</span>`;
      }
    } else {
      if (!slot.classList.contains('flash-rem')) {
        slot.className = 'buf-slot empty';
        slot.innerHTML = `<span class="slot-idx">[${i}]</span><span class="slot-val">—</span>`;
      }
    }
  }
  document.getElementById('buf-meta').textContent = `${simCount} / ${BUF_SIZE} slots used`;
  document.getElementById('ptr-head').textContent = head;
  document.getElementById('ptr-tail').textContent = tail;
  document.getElementById('stat-inbuf').textContent = simCount;
}

function buildLocalThreadCards(nP, nC) {
  nP = nP || +document.getElementById('prod-count').textContent;
  nC = nC || +document.getElementById('cons-count').textContent;
  producers = Array.from({length: nP}, () => ({ state:'sleeping', progress:0, items:0 }));
  consumers = Array.from({length: nC}, () => ({ state:'sleeping', progress:0, items:0 }));
  const grid = document.getElementById('threads-grid');
  grid.innerHTML = '';
  producers.forEach((_, i) => {
    const d = document.createElement('div');
    d.className = 'thread-card producer';
    d.id = `th-prod-${i}`;
    d.innerHTML = `<div class="thread-header"><div class="thread-dot"></div>
      <span class="thread-name">Producer ${i+1}</span>
      <span class="thread-state state-sleeping" id="th-prod-${i}-state">Idle</span></div>
      <div class="thread-progress"><div class="thread-progress-fill" id="th-prod-${i}-bar" style="width:0%"></div></div>
      <div class="thread-count" id="th-prod-${i}-count">Items: 0</div>`;
    grid.appendChild(d);
  });
  consumers.forEach((_, i) => {
    const d = document.createElement('div');
    d.className = 'thread-card consumer';
    d.id = `th-cons-${i}`;
    d.innerHTML = `<div class="thread-header"><div class="thread-dot"></div>
      <span class="thread-name">Consumer ${i+1}</span>
      <span class="thread-state state-sleeping" id="th-cons-${i}-state">Idle</span></div>
      <div class="thread-progress"><div class="thread-progress-fill" id="th-cons-${i}-bar" style="width:0%"></div></div>
      <div class="thread-count" id="th-cons-${i}-count">Items: 0</div>`;
    grid.appendChild(d);
  });
}

function renderLocalThread(type, id) {
  const prefix = type === 'producer' ? 'th-prod-' : 'th-cons-';
  const thread  = type === 'producer' ? producers[id] : consumers[id];
  const card    = document.getElementById(prefix + id);
  const stateEl = document.getElementById(prefix + id + '-state');
  const bar     = document.getElementById(prefix + id + '-bar');
  const cntEl   = document.getElementById(prefix + id + '-count');
  if (!card) return;

  card.className = 'thread-card ' + type + (thread.state === 'waiting' ? ' waiting' : '');
  if (thread.state === 'running') {
    stateEl.className = 'thread-state state-running'; stateEl.textContent = 'Running';
    card.classList.add(type === 'producer' ? 'active-producer' : 'active-consumer');
  } else if (thread.state === 'waiting') {
    stateEl.className = 'thread-state state-waiting'; stateEl.textContent = 'Waiting';
    card.classList.remove('active-producer', 'active-consumer');
  } else {
    stateEl.className = 'thread-state state-sleeping'; stateEl.textContent = 'Idle';
    card.classList.remove('active-producer', 'active-consumer');
  }
  bar.style.width = thread.progress + '%';
  if (cntEl) cntEl.textContent = `Items: ${thread.items || 0}`;
}

function syncStats() {
  document.getElementById('stat-produced').textContent = simStats.produced;
  document.getElementById('stat-consumed').textContent = simStats.consumed;
  document.getElementById('stat-waiting').textContent  = simStats.waiting;
}

// ─── Init ─────────────────────────────────────────────────────────
BUF_SIZE = 6;
buildBuffer(BUF_SIZE);
buildLocalThreadCards(2, 2);
updateSemDisplay(6, 0, 1, 6);
initSocket();
