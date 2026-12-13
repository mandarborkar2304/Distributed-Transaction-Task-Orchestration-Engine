// ── Simulation State & Config ──────────────────────────────────────────────
const state = {
  isLive: false,
  rps: 1133,
  vus: 500,
  p95: 966.8,
  collisionRate: 0.657,
  drainRate: 560,
  poolConns: 25,
  worker1Crashed: false,
  worker2Crashed: false,
  redisPaused: false,
  queue: {
    pending: 1240,
    running: 60,
    completed: 188700,
    dlq: 0
  },
  workers: [
    { id: 'worker-go-01', hb: 9.8, leases: 24, maxLeases: 50, crashed: false },
    { id: 'worker-go-02', hb: 7.2, leases: 26, maxLeases: 50, crashed: false },
    { id: 'worker-py-sandbox', hb: 4.5, leases: 10, maxLeases: 10, crashed: false }
  ]
};

// ── Architectural Nodes Definition ─────────────────────────────────────────
// Fixed node boxes representing the 5 primary pipeline stages + DLQ & Egress
const nodes = [
  { id: 'clients',  label: 'Clients / VUs',   sub: 'HTTP Ingress',        tag: 'k6 Load',      x: 0.08, y: 0.50, color: '#94A3B8', icon: '👤' },
  { id: 'gateway',  label: 'Go Gateway',      sub: ':8080 Goroutines',    tag: 'pgxpool',      x: 0.27, y: 0.50, color: '#38BDF8', icon: '⚡' },
  { id: 'redis',    label: 'Redis 7 Fast-Path', sub: 'L1 Atomic Lua',     tag: 'Sub-ms L1',    x: 0.50, y: 0.25, color: '#A855F7', icon: '🔥' },
  { id: 'postgres', label: 'PostgreSQL 16',   sub: 'Transactional Outbox',tag: 'jobs & tasks', x: 0.50, y: 0.75, color: '#38BDF8', icon: '🐘' },
  { id: 'workers',  label: 'Worker Pool',     sub: 'SKIP LOCKED',         tag: '50-Batch',     x: 0.73, y: 0.50, color: '#34D399', icon: '⚙️' },
  { id: 'complete', label: 'Task Sink',       sub: 'Completed 200 OK',    tag: '188.7k Done',  x: 0.92, y: 0.25, color: '#34D399', icon: '✓' },
  { id: 'dlq',      label: 'DLQ / Watchdog',  sub: 'Reaper Daemon',       tag: 'Max Retries',  x: 0.92, y: 0.75, color: '#F43F5E', icon: '🛡️' }
];

const NODE_WIDTH = 132;
const NODE_HEIGHT = 56;

// Helper: compute cubic Bézier point B(t)
function cubicBezierPoint(p0, p1, p2, p3, t) {
  const u = 1 - t;
  const tt = t * t;
  const uu = u * u;
  const uuu = uu * u;
  const ttt = tt * t;
  return {
    x: uuu * p0.x + 3 * uu * t * p1.x + 3 * u * tt * p2.x + ttt * p3.x,
    y: uuu * p0.y + 3 * uu * t * p1.y + 3 * u * tt * p2.y + ttt * p3.y
  };
}

// Canvas Setup
const canvas = document.getElementById('pipelineCanvas');
const ctx = canvas.getContext('2d');

function resizeCanvas() {
  const rect = canvas.getBoundingClientRect();
  const dpr = window.devicePixelRatio || 1;
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  ctx.setTransform(1, 0, 0, 1, 0, 0); // reset scale
  ctx.scale(dpr, dpr);
}
window.addEventListener('resize', resizeCanvas);
resizeCanvas();

// ── Spline Path Definitions ────────────────────────────────────────────────
// Generates cubic Bézier control points connecting node centers
function getSplines(w, h) {
  const getNode = (id) => nodes.find(n => n.id === id);

  const nClient   = getNode('clients');
  const nGateway  = getNode('gateway');
  const nRedis    = getNode('redis');
  const nPostgres = getNode('postgres');
  const nWorker   = getNode('workers');
  const nComplete = getNode('complete');
  const nDlq      = getNode('dlq');

  const halfW = NODE_WIDTH / 2;

  // 1. Ingress: Clients (center-right) -> Gateway (center-left)
  const pClientOut = { x: nClient.x * w + halfW, y: nClient.y * h };
  const pGatewayIn = { x: nGateway.x * w - halfW, y: nGateway.y * h };
  const dx1 = pGatewayIn.x - pClientOut.x;
  const sIngress = {
    name: 'ingress',
    p0: pClientOut,
    p1: { x: pClientOut.x + dx1 * 0.5, y: pClientOut.y },
    p2: { x: pClientOut.x + dx1 * 0.5, y: pGatewayIn.y },
    p3: pGatewayIn
  };

  // 2. Gateway (center-right) -> Redis (center-left)
  const pGatewayOut = { x: nGateway.x * w + halfW, y: nGateway.y * h };
  const pRedisIn    = { x: nRedis.x * w - halfW, y: nRedis.y * h };
  const dx2 = pRedisIn.x - pGatewayOut.x;
  const sGatewayRedis = {
    name: 'gateway_redis',
    p0: pGatewayOut,
    p1: { x: pGatewayOut.x + dx2 * 0.5, y: pGatewayOut.y },
    p2: { x: pGatewayOut.x + dx2 * 0.5, y: pRedisIn.y },
    p3: pRedisIn
  };

  // 3. Gateway (center-right) -> Postgres Outbox (center-left)
  const pPostgresIn = { x: nPostgres.x * w - halfW, y: nPostgres.y * h };
  const dx3 = pPostgresIn.x - pGatewayOut.x;
  const sGatewayPostgres = {
    name: 'gateway_postgres',
    p0: pGatewayOut,
    p1: { x: pGatewayOut.x + dx3 * 0.5, y: pGatewayOut.y },
    p2: { x: pGatewayOut.x + dx3 * 0.5, y: pPostgresIn.y },
    p3: pPostgresIn
  };

  // 4. Redis Fast-Path Hit: Arching spline short-circuiting back to Clients
  const pRedisOut = { x: nRedis.x * w - halfW, y: nRedis.y * h };
  const pClientInTop = { x: nClient.x * w, y: nClient.y * h - (NODE_HEIGHT / 2) };
  const sRedisReturn = {
    name: 'redis_return',
    p0: pRedisOut,
    p1: { x: (pRedisOut.x + pClientInTop.x) * 0.5, y: Math.min(pRedisOut.y, pClientInTop.y) - 55 },
    p2: { x: pClientInTop.x + 30, y: Math.min(pRedisOut.y, pClientInTop.y) - 55 },
    p3: pClientInTop
  };

  // 5. Postgres Outbox -> Workers (SKIP LOCKED)
  const pPostgresOut = { x: nPostgres.x * w + halfW, y: nPostgres.y * h };
  const pWorkerIn    = { x: nWorker.x * w - halfW, y: nWorker.y * h };
  const dx5 = pWorkerIn.x - pPostgresOut.x;
  const sPostgresWorker = {
    name: 'postgres_worker',
    p0: pPostgresOut,
    p1: { x: pPostgresOut.x + dx5 * 0.5, y: pPostgresOut.y },
    p2: { x: pPostgresOut.x + dx5 * 0.5, y: pWorkerIn.y },
    p3: pWorkerIn
  };

  // 6. Workers -> Task Sink (Completed)
  const pWorkerOut   = { x: nWorker.x * w + halfW, y: nWorker.y * h };
  const pCompleteIn  = { x: nComplete.x * w - halfW, y: nComplete.y * h };
  const dx6 = pCompleteIn.x - pWorkerOut.x;
  const sWorkerComplete = {
    name: 'worker_complete',
    p0: pWorkerOut,
    p1: { x: pWorkerOut.x + dx6 * 0.5, y: pWorkerOut.y },
    p2: { x: pWorkerOut.x + dx6 * 0.5, y: pCompleteIn.y },
    p3: pCompleteIn
  };

  // 7. Workers -> DLQ (Poison Pill / Retries Exhausted)
  const pDlqIn = { x: nDlq.x * w - halfW, y: nDlq.y * h };
  const dx7 = pDlqIn.x - pWorkerOut.x;
  const sWorkerDlq = {
    name: 'worker_dlq',
    p0: pWorkerOut,
    p1: { x: pWorkerOut.x + dx7 * 0.5, y: pWorkerOut.y },
    p2: { x: pWorkerOut.x + dx7 * 0.5, y: pDlqIn.y },
    p3: pDlqIn
  };

  // 8. DLQ -> Postgres (Watchdog Sweep & Reclaim)
  const pDlqOutBottom = { x: nDlq.x * w - halfW, y: nDlq.y * h + (NODE_HEIGHT / 2) };
  const pPostgresInBottom = { x: nPostgres.x * w + halfW, y: nPostgres.y * h + (NODE_HEIGHT / 2) };
  const sDlqReap = {
    name: 'dlq_reap',
    p0: pDlqOutBottom,
    p1: { x: (pDlqOutBottom.x + pPostgresInBottom.x) * 0.5, y: pDlqOutBottom.y + 40 },
    p2: { x: (pDlqOutBottom.x + pPostgresInBottom.x) * 0.5, y: pPostgresInBottom.y + 40 },
    p3: pPostgresInBottom
  };

  return {
    sIngress,
    sGatewayRedis,
    sGatewayPostgres,
    sRedisReturn,
    sPostgresWorker,
    sWorkerComplete,
    sWorkerDlq,
    sDlqReap
  };
}

// ── Particle System ────────────────────────────────────────────────────────
const particles = [];
const MAX_PARTICLES = 300;

class SplineParticle {
  constructor(spline, color, type, nextAction = null) {
    this.spline = spline;
    this.color = color;
    this.type = type;
    this.nextAction = nextAction;
    this.t = 0;
    this.speed = 0.015 + Math.random() * 0.016;
    this.size = 2.4;
  }
}

function spawnParticleSequence() {
  if (particles.length >= MAX_PARTICLES) return;

  const rateMultiplier = state.rps / 800;
  if (Math.random() > 0.16 * rateMultiplier) return;

  const splines = getSplines(canvas.getBoundingClientRect().width, canvas.getBoundingClientRect().height);
  const isHit = Math.random() < state.collisionRate && !state.redisPaused;

  if (isHit) {
    // Fast-path flow: Client -> Gateway (Cyan/Purple) -> Redis -> Client (Purple short-circuit)
    particles.push(new SplineParticle(splines.sIngress, '#A855F7', 'fastpath', () => {
      particles.push(new SplineParticle(splines.sGatewayRedis, '#A855F7', 'fastpath', () => {
        particles.push(new SplineParticle(splines.sRedisReturn, '#A855F7', 'fastpath_return'));
      }));
    }));
  } else {
    // Fresh Ingestion Outbox Flow: Client -> Gateway -> Postgres -> Worker -> Complete
    particles.push(new SplineParticle(splines.sIngress, '#38BDF8', 'outbox', () => {
      particles.push(new SplineParticle(splines.sGatewayPostgres, '#38BDF8', 'outbox', () => {
        particles.push(new SplineParticle(splines.sPostgresWorker, '#34D399', 'worker', () => {
          particles.push(new SplineParticle(splines.sWorkerComplete, '#34D399', 'complete'));
        }));
      }));
    }));
  }
}

// ── Canvas Render Loop ────────────────────────────────────────────────────
function renderPipeline() {
  const w = canvas.getBoundingClientRect().width;
  const h = canvas.getBoundingClientRect().height;

  ctx.clearRect(0, 0, w, h);

  const splines = getSplines(w, h);

  // 1. Draw Static Directed Spline Tracks
  const trackList = [
    splines.sIngress,
    splines.sGatewayRedis,
    splines.sGatewayPostgres,
    splines.sRedisReturn,
    splines.sPostgresWorker,
    splines.sWorkerComplete,
    splines.sWorkerDlq
  ];

  ctx.lineWidth = 1.2;
  trackList.forEach(s => {
    ctx.beginPath();
    ctx.moveTo(s.p0.x, s.p0.y);
    ctx.bezierCurveTo(s.p1.x, s.p1.y, s.p2.x, s.p2.y, s.p3.x, s.p3.y);
    if (s.name === 'redis_return') {
      ctx.strokeStyle = 'rgba(168, 85, 247, 0.15)';
      ctx.setLineDash([4, 4]);
    } else {
      ctx.strokeStyle = 'rgba(255, 255, 255, 0.055)';
      ctx.setLineDash([]);
    }
    ctx.stroke();
  });
  ctx.setLineDash([]);

  // 2. Draw & Advance Particles along Directed Splines
  for (let i = particles.length - 1; i >= 0; i--) {
    const p = particles[i];
    p.t += p.speed;

    if (p.t >= 1.0) {
      if (p.nextAction) {
        p.nextAction();
      }
      particles.splice(i, 1);
      continue;
    }

    // Exact cubic Bézier point calculation
    const pt = cubicBezierPoint(p.spline.p0, p.spline.p1, p.spline.p2, p.spline.p3, p.t);

    // Optional comet trail (sample slightly behind)
    if (p.t > 0.04) {
      const ptTrail = cubicBezierPoint(p.spline.p0, p.spline.p1, p.spline.p2, p.spline.p3, p.t - 0.035);
      ctx.strokeStyle = p.color;
      ctx.lineWidth = p.size * 0.8;
      ctx.globalAlpha = 0.35;
      ctx.beginPath();
      ctx.moveTo(ptTrail.x, ptTrail.y);
      ctx.lineTo(pt.x, pt.y);
      ctx.stroke();
      ctx.globalAlpha = 1.0;
    }

    ctx.fillStyle = p.color;
    ctx.shadowColor = p.color;
    ctx.shadowBlur = 6;
    ctx.beginPath();
    ctx.arc(pt.x, pt.y, p.size, 0, Math.PI * 2);
    ctx.fill();
    ctx.shadowBlur = 0;
  }

  // 3. Draw Fixed Architectural Node Cards
  nodes.forEach(n => {
    const nx = n.x * w;
    const ny = n.y * h;
    const x = nx - NODE_WIDTH / 2;
    const y = ny - NODE_HEIGHT / 2;

    // Node Container Surface
    ctx.fillStyle = '#0E1015';
    ctx.strokeStyle = 'rgba(255, 255, 255, 0.08)';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.roundRect(x, y, NODE_WIDTH, NODE_HEIGHT, 8);
    ctx.fill();
    ctx.stroke();

    // Subtle Left Color Accent Bar
    ctx.fillStyle = n.color;
    ctx.beginPath();
    ctx.roundRect(x, y + 10, 2.5, NODE_HEIGHT - 20, 1.25);
    ctx.fill();

    // Node Title
    ctx.font = '600 12px Inter, system-ui, sans-serif';
    ctx.fillStyle = '#F8FAFC';
    ctx.textAlign = 'left';
    ctx.fillText(n.label, x + 10, y + 21);

    // Node Subtitle
    ctx.font = '500 10px JetBrains Mono, monospace';
    ctx.fillStyle = '#64748B';
    ctx.fillText(n.sub, x + 10, y + 36);

    // Micro-badge in Top Right
    ctx.font = '500 9px JetBrains Mono, monospace';
    ctx.fillStyle = n.color;
    ctx.textAlign = 'right';
    ctx.fillText(n.tag, x + NODE_WIDTH - 8, y + 20);
  });

  spawnParticleSequence();
  requestAnimationFrame(renderPipeline);
}
requestAnimationFrame(renderPipeline);

// ── Log Telemetry Terminal ─────────────────────────────────────────────────
const logTerminal = document.getElementById('logTerminal');
const logEntries = [];
let currentFilter = 'all';

function addLog(type, tag, msg) {
  const now = new Date();
  const h = String(now.getHours()).padStart(2, '0');
  const m = String(now.getMinutes()).padStart(2, '0');
  const s = String(now.getSeconds()).padStart(2, '0');
  const ms = String(now.getMilliseconds()).padStart(3, '0');
  const us = String(Math.floor(Math.random() * 900) + 100);
  const timeStr = `${h}:${m}:${s}.${ms}${us}`;

  const entry = { timeStr, type, tag, msg };
  logEntries.push(entry);
  if (logEntries.length > 100) logEntries.shift();

  if (currentFilter === 'all' || currentFilter === type) {
    appendLogToDOM(entry);
  }
}

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function formatLogMsg(msg) {
  // Syntax highlight UUIDs, keys, and metrics in log stream
  return escapeHtml(msg)
    .replace(/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/gi, '<span class="log-uuid">$1</span>')
    .replace(/\b([a-f0-9]{8})\b/g, '<span class="log-uuid">$1</span>')
    .replace(/\b(user_\d+)\b/g, '<span class="log-uuid">$1</span>')
    .replace(/\b(\d+\.?\d*ms|\d+\.?\d*s|\d+\s*req\/s|\d+\s*VUs)\b/g, '<span class="log-stat">$1</span>');
}

function appendLogToDOM(entry) {
  const row = document.createElement('div');
  row.className = 'log-entry';
  row.innerHTML = `
    <span class="log-ts">[${entry.timeStr}]</span>
    <span class="log-tag ${entry.type}">${entry.tag}</span>
    <span class="log-msg">${formatLogMsg(entry.msg)}</span>
  `;
  logTerminal.appendChild(row);
  while (logTerminal.children.length > 100) {
    logTerminal.removeChild(logTerminal.firstChild);
  }
  logTerminal.scrollTop = logTerminal.scrollHeight;
}

function renderFilteredLogs() {
  logTerminal.innerHTML = '';
  logEntries.forEach(entry => {
    if (currentFilter === 'all' || currentFilter === entry.type) {
      appendLogToDOM(entry);
    }
  });
}

document.querySelectorAll('.filter-pill').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('.filter-pill').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    currentFilter = btn.dataset.filter;
    renderFilteredLogs();
  });
});

// ── Synthetic Event Generator ─────────────────────────────────────────────
function randomUUID() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    const v = c === 'x' ? r : (r & 0x3 | 0x8);
    return v.toString(16);
  });
}

setInterval(() => {
  if (state.isLive) return;

  const rand = Math.random();
  if (rand < 0.45 && !state.redisPaused) {
    const key = `user_${Math.floor(Math.random() * 5000)}`;
    const lat = (0.28 + Math.random() * 0.45).toFixed(2);
    addLog('idemp', 'IDEMP-HIT', `Key ${key} resolved via Redis in ${lat}ms (cached: true)`);
  } else if (rand < 0.85) {
    const id = randomUUID().slice(0, 8);
    addLog('outbox', 'OUTBOX-INSERT', `Job ${id} committed to PostgreSQL outbox (tx: read_committed)`);
    state.queue.completed++;
  } else {
    const id = randomUUID().slice(0, 8);
    const w = state.workers[Math.floor(Math.random() * 2)].id;
    addLog('claim', 'CLAIMED', `Task ${id} claimed via SKIP LOCKED by ${w} (batch: 50)`);
  }
}, 380);

// ── Worker Heartbeat Tickers ──────────────────────────────────────────────
setInterval(() => {
  state.workers.forEach((w, idx) => {
    if (w.crashed) {
      w.hb = Math.max(0, w.hb - 0.1);
    } else {
      w.hb -= 0.1;
      if (w.hb <= 0) {
        w.hb = 10.0; // Pulse heartbeat
        addLog('hb', 'HEARTBEAT', `${w.id} renewed heartbeat_at in PostgreSQL & Redis TTL (60s)`);
      }
    }

    const pct = (w.hb / 10.0) * 100;
    const fillEl = document.getElementById(`hbFillWorker${idx === 0 ? '1' : idx === 1 ? '2' : 'Py'}`);
    const secEl = document.getElementById(`hbSecWorker${idx === 0 ? '1' : idx === 1 ? '2' : 'Py'}`);

    if (fillEl && secEl) {
      fillEl.style.width = `${pct}%`;
      secEl.textContent = `${w.hb.toFixed(1)}s`;
      if (w.hb > 5) fillEl.style.backgroundColor = 'var(--emerald)';
      else if (w.hb > 2) fillEl.style.backgroundColor = 'var(--amber)';
      else fillEl.style.backgroundColor = 'var(--rose)';
    }
  });
}, 100);

// ── Interactive Sliders ───────────────────────────────────────────────────
const sliderRps = document.getElementById('sliderRps');
const valRps = document.getElementById('valRps');
const kpiRps = document.getElementById('kpiRps');
const kpiVus = document.getElementById('kpiVus');

sliderRps.addEventListener('input', (e) => {
  state.rps = parseInt(e.target.value);
  state.vus = Math.round(state.rps * 0.44);
  valRps.textContent = `${state.rps.toLocaleString()} req/s (${state.vus} VUs)`;
  kpiRps.textContent = state.rps.toLocaleString();
  kpiVus.textContent = state.vus.toLocaleString();
  state.drainRate = Math.min(1200, Math.round(state.rps * 0.49));
  document.getElementById('kpiDrainRate').textContent = state.drainRate;
});

const sliderCollision = document.getElementById('sliderCollision');
const valCollision = document.getElementById('valCollision');
const kpiHitRate = document.getElementById('kpiHitRate');

sliderCollision.addEventListener('input', (e) => {
  state.collisionRate = parseInt(e.target.value) / 100;
  valCollision.textContent = `${e.target.value}% Hot-Key Storm`;
  kpiHitRate.textContent = `${e.target.value}%`;
});

// ── Chaos Actions ─────────────────────────────────────────────────────────

// 1. Crash Go Worker 2 (SIGKILL)
const btnCrashWorker = document.getElementById('btnCrashWorker');
const cardWorker2 = document.getElementById('cardWorker2');
const statusWorker2 = document.getElementById('statusWorker2');

btnCrashWorker.addEventListener('click', () => {
  state.workers[1].crashed = true;
  cardWorker2.classList.add('crashed');
  statusWorker2.textContent = 'CRASHED';
  statusWorker2.style.color = 'var(--rose)';
  addLog('dlq', 'SIGKILL', 'Worker worker-go-02 process terminated unexpectedly (host OOM)');

  const clusterStatus = document.getElementById('clusterStatusBadge');
  const clusterText = document.getElementById('clusterStatusText');
  clusterStatus.className = 'cluster-status amber';
  clusterText.textContent = 'DEGRADED: WORKER REAPING';

  // Trigger Watchdog Reaper after 2.5 seconds
  setTimeout(() => {
    addLog('reaper', 'REAPER-SWEEP', 'Watchdog sweep: detected stale heartbeat (>30s) on worker-go-02 tasks');
    addLog('reaper', 'LOCK-EVICT', 'Unconditionally deleted Redis distributed lock key lock:task:c298f...');
    addLog('reaper', 'RE-QUEUED', 'Task c298f... reset to PENDING (retry_count incremented 0 -> 1)');

    // Animate amber reap spline particles back to Postgres
    const splines = getSplines(canvas.getBoundingClientRect().width, canvas.getBoundingClientRect().height);
    particles.push(new SplineParticle(splines.sDlqReap, '#F59E0B', 'reaper'));
    
    // Recover Worker 2 after 6s
    setTimeout(() => {
      state.workers[1].crashed = false;
      state.workers[1].hb = 10.0;
      cardWorker2.classList.remove('crashed');
      statusWorker2.textContent = 'ACTIVE';
      statusWorker2.style.color = 'var(--emerald)';
      clusterStatus.className = 'cluster-status';
      clusterText.textContent = 'CLUSTER HEALTHY';
      addLog('claim', 'RESTARTED', 'worker-go-02 provisioned new pod -> resumed SKIP LOCKED polling');
    }, 3000);
  }, 2500);
});

// 2. Freeze Redis (3.4s Chaos)
const btnRedisFreeze = document.getElementById('btnRedisFreeze');
btnRedisFreeze.addEventListener('click', () => {
  state.redisPaused = true;
  const prevHitRate = kpiHitRate.textContent;
  kpiHitRate.textContent = '0.0%';
  document.getElementById('kpiHitRate').style.color = 'var(--amber)';

  const clusterStatus = document.getElementById('clusterStatusBadge');
  const clusterText = document.getElementById('clusterStatusText');
  clusterStatus.className = 'cluster-status amber';
  clusterText.textContent = 'CHAOS: REDIS FREEZE (3.4s)';

  addLog('reaper', 'REDIS-PAUSE', 'Chaos injection: docker pause redis container (3.4s stall)');
  addLog('outbox', 'FALLTHROUGH', 'Go Gateway detected i/o timeout -> graceful fallthrough to PostgreSQL ON CONFLICT');

  setTimeout(() => {
    state.redisPaused = false;
    kpiHitRate.textContent = prevHitRate;
    document.getElementById('kpiHitRate').style.color = 'var(--text)';
    clusterStatus.className = 'cluster-status';
    clusterText.textContent = 'CLUSTER HEALTHY';
    addLog('idemp', 'REDIS-RESUME', 'Redis unpaused -> sub-millisecond fast-path restored (0 dropped requests)');
  }, 3424);
});

// 3. Inject Poison Pill Task
const btnInjectPoison = document.getElementById('btnInjectPoison');
btnInjectPoison.addEventListener('click', () => {
  const id = randomUUID().slice(0, 8);
  addLog('dlq', 'POISON-INJECT', `Task ${id} injected with corrupt payload`);
  
  // Simulate retries
  setTimeout(() => {
    addLog('reaper', 'RETRY-1', `Task ${id} handler raised PaymentDeclined -> backoff sleep 1.2s (retry 1/3)`);
  }, 1000);

  setTimeout(() => {
    addLog('reaper', 'RETRY-2', `Task ${id} handler raised PaymentDeclined -> backoff sleep 2.8s (retry 2/3)`);
  }, 2200);

  setTimeout(() => {
    addLog('dlq', 'DEAD-LETTER', `Task ${id} exceeded max_retries (3) -> promoted to DEAD_LETTER; parent job marked FAILED`);
    state.queue.dlq++;
    document.getElementById('txtDlq').textContent = state.queue.dlq;
    
    // Spawn Rose particle traveling directly down spline into DLQ
    const splines = getSplines(canvas.getBoundingClientRect().width, canvas.getBoundingClientRect().height);
    particles.push(new SplineParticle(splines.sWorkerDlq, '#F43F5E', 'dlq'));
  }, 3600);
});

// 4. Burst Stress 1,500 VUs
const btnBurstStress = document.getElementById('btnBurstStress');
btnBurstStress.addEventListener('click', () => {
  sliderRps.value = 2500;
  sliderRps.dispatchEvent(new Event('input'));
  document.getElementById('kpiPoolConns').innerHTML = '150 <span style="font-size: 13px; color: var(--amber)">/ 150 (SATURATED)</span>';
  document.getElementById('kpiP95').textContent = '2,940.0';
  document.getElementById('kpiP95').style.color = 'var(--amber)';

  const clusterStatus = document.getElementById('clusterStatusBadge');
  const clusterText = document.getElementById('clusterStatusText');
  clusterStatus.className = 'cluster-status amber';
  clusterText.textContent = 'POOL SATURATION: QUEUEING';

  addLog('outbox', 'BURST-STRESS', '1,500 VUs burst stress launched: pgxpool saturated at 150 conns');
  addLog('outbox', 'IN-MEMORY-QUEUE', 'Requests cleanly queued in pgxpool waitlist (0 dropped requests, max latency 4.49s)');

  setTimeout(() => {
    sliderRps.value = 1133;
    sliderRps.dispatchEvent(new Event('input'));
    document.getElementById('kpiPoolConns').innerHTML = '25 <span style="font-size: 13px; color: var(--text-dim)">/ 150</span>';
    document.getElementById('kpiP95').textContent = '966.8';
    document.getElementById('kpiP95').style.color = 'var(--text)';
    clusterStatus.className = 'cluster-status';
    clusterText.textContent = 'CLUSTER HEALTHY';
    addLog('outbox', 'BURST-DRAIN', 'Queue drained successfully. Ingestion returned to 1,133 RPS baseline.');
  }, 6000);
});

// ── Live Telemetry Poller ─────────────────────────────────────────────────
const btnModeSim = document.getElementById('btnModeSim');
const btnModeLive = document.getElementById('btnModeLive');
let livePollTimer = null;

btnModeSim.addEventListener('click', () => {
  state.isLive = false;
  if (livePollTimer) {
    clearTimeout(livePollTimer);
    livePollTimer = null;
  }
  btnModeSim.classList.add('active');
  btnModeLive.classList.remove('active');
  addLog('outbox', 'MODE', 'Switched to Interactive Simulation & Chaos Mode');
});

btnModeLive.addEventListener('click', () => {
  state.isLive = true;
  if (livePollTimer) {
    clearTimeout(livePollTimer);
    livePollTimer = null;
  }
  btnModeLive.classList.add('active');
  btnModeSim.classList.remove('active');
  addLog('outbox', 'MODE', 'Switched to Live Engine Telemetry (Polling :8080/metrics)');
  pollLiveMetrics();
});

async function pollLiveMetrics() {
  if (!state.isLive) return;
  try {
    const resp = await fetch('http://localhost:8080/metrics');
    if (resp.ok) {
      const text = await resp.text();
      const reqMatches = [...text.matchAll(/^gateway_requests_total\{[^}]*\}\s+([0-9.eE+-]+)/gm)];
      const hitMatch = text.match(/^gateway_idempotency_hits_total\s+([0-9.eE+-]+)/m);
      if (reqMatches.length > 0) {
        const totalReqs = reqMatches.reduce((sum, m) => sum + Number(m[1]), 0);
        kpiRps.textContent = Math.round(totalReqs).toLocaleString();
      }
      if (hitMatch) {
        kpiHitRate.textContent = `${Math.round(Number(hitMatch[1])).toLocaleString()} hits`;
      }
      document.getElementById('clusterStatusBadge').className = 'cluster-status';
      document.getElementById('clusterStatusText').textContent = 'LIVE: CONNECTED (:8080)';
    }
  } catch (e) {
    document.getElementById('clusterStatusBadge').className = 'cluster-status amber';
    document.getElementById('clusterStatusText').textContent = 'POLL RETRY: GATEWAY OFFLINE';
  }
  if (state.isLive) {
    livePollTimer = setTimeout(pollLiveMetrics, 2000);
  }
}

// Initial system log entries
addLog('outbox', 'SYS-INIT', 'Distributed Transaction Engine console initialized');
addLog('idemp', 'REDIS-READY', 'Redis 7 connection pool established (PoolSize: 500)');
addLog('outbox', 'PG-READY', 'pgxpool v5 initialized (MaxConns: 150, MinConns: 25)');
addLog('claim', 'WORKERS-READY', 'Go Worker Pool active: SELECT FOR UPDATE SKIP LOCKED 50-batch');
