/**
 * performance-routes.js
 * Rotas completas de Performance Testing — k6 + IA + SSE
 * Versão standalone (sem autenticação)
 */

const { spawn } = require('child_process');
const path   = require('path');
const fs     = require('fs');
const { OpenAI } = require('openai');

const PERF_DIR = path.join(__dirname, 'perf-tests');
['scripts', 'results', 'saved'].forEach(d =>
    fs.mkdirSync(path.join(PERF_DIR, d), { recursive: true })
);

// ── Logger colorido ────────────────────────────────────────────
const RESET  = '\x1b[0m';
const BOLD   = '\x1b[1m';
const DIM    = '\x1b[2m';
const PINK   = '\x1b[35m';
const CYAN   = '\x1b[36m';
const GREEN  = '\x1b[32m';
const YELLOW = '\x1b[33m';
const RED    = '\x1b[31m';
const BLUE   = '\x1b[34m';
const WHITE  = '\x1b[37m';

function ts() {
    return `${DIM}[${new Date().toTimeString().slice(0,8)}]${RESET}`;
}

const log = {
    info  : (tag, msg) => console.log(`${ts()} ${CYAN}${BOLD}[PERF]${RESET} ${CYAN}${tag}${RESET}  ${msg}`),
    ok    : (tag, msg) => console.log(`${ts()} ${GREEN}${BOLD}[PERF]${RESET} ${GREEN}${tag}${RESET}  ${msg}`),
    warn  : (tag, msg) => console.log(`${ts()} ${YELLOW}${BOLD}[PERF]${RESET} ${YELLOW}${tag}${RESET}  ${msg}`),
    error : (tag, msg) => console.log(`${ts()} ${RED}${BOLD}[PERF]${RESET} ${RED}${tag}${RESET}  ${msg}`),
    ai    : (tag, msg) => console.log(`${ts()} ${PINK}${BOLD}[PERF]${RESET} ${PINK}${tag}${RESET}  ${msg}`),
    metric: (tag, msg) => console.log(`${ts()} ${BLUE}${BOLD}[PERF]${RESET} ${BLUE}${tag}${RESET}  ${msg}`),
    k6    : (line)     => console.log(`${ts()} ${DIM}[k6 ]${RESET}   ${WHITE}${line}${RESET}`),
};

// ── SSE clients para execução ao vivo ──────────────────────────
let _perfProc       = null;
let _perfSSEClients = new Set();

// ── Tokens de execução temporários ──────────────────────────────
const TOKENS_FILE = path.join(PERF_DIR, 'tokens.json');

function _loadTokens() {
    try {
        if (fs.existsSync(TOKENS_FILE)) {
            const raw  = fs.readFileSync(TOKENS_FILE, 'utf8');
            const data = JSON.parse(raw);
            const now = Date.now();
            return Object.fromEntries(
                Object.entries(data).filter(([, v]) => v.expiresAt > now)
            );
        }
    } catch(e) {}
    return {};
}

function _saveTokens(obj) {
    try { fs.writeFileSync(TOKENS_FILE, JSON.stringify(obj), 'utf8'); } catch(e) {}
}

let _runTokens = _loadTokens();

function createRunToken(testId) {
    const token = require('crypto').randomBytes(24).toString('hex');
    const now = Date.now();
    _runTokens = Object.fromEntries(
        Object.entries(_runTokens).filter(([, v]) => v.expiresAt > now)
    );
    _runTokens[token] = { testId, expiresAt: now + 2 * 60 * 60 * 1000 };
    _saveTokens(_runTokens);
    return token;
}

function validateRunToken(token, testId) {
    const entry = _runTokens[token];
    if (!entry) return false;
    if (entry.expiresAt < Date.now()) {
        delete _runTokens[token];
        _saveTokens(_runTokens);
        return false;
    }
    if (entry.testId !== testId) return false;
    return true;
}

function broadcast(data) {
    const msg = `data: ${JSON.stringify(data)}\n\n`;
    _perfSSEClients.forEach(c => { try { c.write(msg); } catch(e) {} });
}

// ═══════════════════════════════════════════════════════════════
//  MOTOR DE MÉTRICAS INCREMENTAL
// ═══════════════════════════════════════════════════════════════

const RESERVOIR_MAX  = 20_000;
const TIMELINE_MAX   = 300;
const READ_CHUNK_MAX = 5 * 1024 * 1024;
const MAX_RUN_MS     = 90 * 60 * 1000;

function initRunState() {
    return {
        totalReqs : 0, failedReqs: 0,
        maxVUs    : 0, currentVUs: 0, lastVUTime: 0,
        latCount  : 0, latMean: 0, latM2: 0,
        latMin    : Infinity, latMax: 0,
        reservoir : [], reservoirN: 0,
        reqsBySecond: {}, latSumBySecond: {}, latCntBySecond: {},
        filePos: 0,
    };
}

function _processLines(lines, st) {
    for (const line of lines) {
        try {
            const obj = JSON.parse(line);
            if (obj.type !== 'Point') continue;
            const { metric, data } = obj;
            const ts = Math.floor(new Date(data.time).getTime() / 1000);

            if (metric === 'vus') {
                const t = new Date(data.time).getTime();
                if (t > st.lastVUTime) { st.lastVUTime = t; st.currentVUs = data.value; }
                if (data.value > st.maxVUs) st.maxVUs = data.value;
            } else if (metric === 'http_reqs') {
                st.totalReqs += data.value;
                st.reqsBySecond[ts] = (st.reqsBySecond[ts] || 0) + data.value;
            } else if (metric === 'http_req_failed') {
                if (data.value === 1) st.failedReqs++;
            } else if (metric === 'http_req_duration') {
                const v = data.value;
                st.latCount++;
                const delta  = v - st.latMean;
                st.latMean  += delta / st.latCount;
                st.latM2    += delta * (v - st.latMean);
                if (v < st.latMin) st.latMin = v;
                if (v > st.latMax) st.latMax = v;
                if (st.reservoir.length < RESERVOIR_MAX) {
                    st.reservoir.push(v);
                } else {
                    const j = Math.floor(Math.random() * st.reservoirN);
                    if (j < RESERVOIR_MAX) st.reservoir[j] = v;
                }
                st.reservoirN++;
                st.latSumBySecond[ts] = (st.latSumBySecond[ts] || 0) + v;
                st.latCntBySecond[ts] = (st.latCntBySecond[ts] || 0) + 1;
            }
        } catch(e) {}
    }
}

function readNewLines(filePath, st) {
    if (!fs.existsSync(filePath)) return 0;
    let fd;
    try {
        fd        = fs.openSync(filePath, 'r');
        const size = fs.fstatSync(fd).size;
        if (size <= st.filePos) return 0;
        const toRead = Math.min(size - st.filePos, READ_CHUNK_MAX);
        const buf    = Buffer.allocUnsafe(toRead);
        const n      = fs.readSync(fd, buf, 0, toRead, st.filePos);
        st.filePos  += n;
        _processLines(buf.slice(0, n).toString('utf8').split('\n').filter(l => l.trim()), st);
        return n;
    } catch(e) { return 0; }
    finally { if (fd !== undefined) try { fs.closeSync(fd); } catch(_) {} }
}

function computeMetrics(st, elapsed) {
    let p95 = 0, p99 = 0;
    if (st.reservoir.length > 0) {
        const s = [...st.reservoir].sort((a, b) => a - b);
        p95 = s[Math.floor(s.length * 0.95)] || 0;
        p99 = s[Math.floor(s.length * 0.99)] || 0;
    }
    const allTs = [...new Set([
        ...Object.keys(st.reqsBySecond),
        ...Object.keys(st.latSumBySecond),
    ])].sort((a, b) => parseInt(a) - parseInt(b)).slice(-TIMELINE_MAX);

    const timeline = allTs.map(ts => ({
        time   : parseInt(ts),
        rps    : st.reqsBySecond[ts] || 0,
        latency: st.latCntBySecond[ts]
            ? Math.round(st.latSumBySecond[ts] / st.latCntBySecond[ts]) : 0,
    }));
    const rpsKeys    = Object.keys(st.reqsBySecond).sort((a,b) => parseInt(a)-parseInt(b));
    const currentRPS = rpsKeys.length > 0 ? st.reqsBySecond[rpsKeys[rpsKeys.length-1]] : 0;
    return {
        currentVUs  : st.currentVUs,
        maxVUs      : st.maxVUs,
        totalReqs   : st.totalReqs,
        failedReqs  : st.failedReqs,
        errorRate   : st.totalReqs > 0 ? (st.failedReqs / st.totalReqs) * 100 : 0,
        currentRPS,
        elapsed,
        latency     : {
            avg: st.latMean,
            p95,
            p99,
            max: st.latMax || 0,
            min: st.latMin === Infinity ? 0 : st.latMin,
        },
        timeline,
        sampleMode  : st.reservoirN > RESERVOIR_MAX,
        totalSamples: st.reservoirN,
    };
}

// ── Fluxo browser (k6/browser) ────────────────────────────────

function normalizePerfFlowSteps(raw) {
    if (!raw) return [];
    if (Array.isArray(raw)) return raw.filter(Boolean);
    if (typeof raw === 'string') {
        try {
            const p = JSON.parse(raw);
            return Array.isArray(p) ? p.filter(Boolean) : [];
        } catch { return []; }
    }
    return [];
}

function escapeJsString(s) {
    return JSON.stringify(s == null ? '' : String(s));
}

function buildStagesForBrowser(config) {
    const rampUp   = config.rampUp || '30s';
    const duration = config.duration || '1m';
    const vus      = Number(config.vus) || 10;
    const tt       = config.testType || 'load';
    switch (tt) {
        case 'stress':
            return [
                { duration: rampUp, target: Math.floor(vus * 0.5) },
                { duration: '30s', target: vus },
                { duration: '30s', target: vus * 2 },
                { duration: rampUp, target: 0 },
            ];
        case 'spike':
            return [
                { duration: '10s', target: 5 },
                { duration: rampUp, target: vus * 4 },
                { duration: '10s', target: 5 },
                { duration: '10s', target: 0 },
            ];
        case 'soak':
            return [
                { duration: rampUp, target: vus },
                { duration: duration, target: vus },
                { duration: rampUp, target: 0 },
            ];
        default:
            return [
                { duration: rampUp, target: vus },
                { duration: duration, target: vus },
                { duration: rampUp, target: 0 },
            ];
    }
}

function emitBrowserStep(step, idx, baseUrl) {
    const action = String(step.action || '').toLowerCase();
    if (action === 'goto' || action === 'navigate') {
        const url = step.url || baseUrl || 'about:blank';
        return `    await page.goto(${escapeJsString(url)}, { waitUntil: 'load' });`;
    }
    if (action === 'fill' || action === 'type') {
        const sel = step.selector || step.css || '';
        const val = step.value ?? step.text ?? '';
        if (!sel) return `    // fill: falta "selector" no passo ${idx + 1}`;
        return `    await page.locator(${escapeJsString(sel)}).fill(${escapeJsString(val)});`;
    }
    if (action === 'click') {
        const sel = step.selector || step.css || '';
        if (!sel) return `    // click: falta "selector" no passo ${idx + 1}`;
        return `    await page.locator(${escapeJsString(sel)}).click();`;
    }
    if (action === 'wait' || action === 'sleep') {
        const ms = Math.max(50, Number(step.ms) || 1000);
        return `    await new Promise((r) => setTimeout(r, ${ms}));`;
    }
    return `    // passo desconhecido (${action}) — ignorado`;
}

function isFluxoConfigComplete(targetType, cfg) {
    const tt = targetType === 'flow' ? 'fluxo' : targetType;
    if (tt !== 'fluxo') return false;
    const u = (cfg.url || '').trim();
    if (!u) return false;
    const steps = normalizePerfFlowSteps(cfg.steps);
    if (steps.length < 2) return false;
    const actions = steps.map((s) => String(s.action || '').toLowerCase());
    const hasGoto  = actions.some((a) => a === 'goto' || a === 'navigate');
    const hasFill  = actions.some((a) => a === 'fill' || a === 'type');
    const hasClick = actions.some((a) => a === 'click');
    return hasGoto && hasFill && hasClick;
}

function isEndpointConfigComplete(targetType, cfg) {
    if (targetType !== 'endpoint') return false;
    return !!(cfg.url || '').trim() && !!(cfg.method || 'get').trim();
}

function inferPerfTestTypeFromMessage(msgNorm) {
    const m = String(msgNorm || '').trim().toLowerCase();
    if (m === 'load' || m === 'carga') return { testType: 'load', testTypeLabel: 'Carga (load)' };
    if (m === 'stress' || m === 'estresse') return { testType: 'stress', testTypeLabel: 'Estresse (stress)' };
    if (m === 'spike' || m === 'pico') return { testType: 'spike', testTypeLabel: 'Pico (spike)' };
    if (m === 'soak' || m === 'resistência' || m === 'resistencia') return { testType: 'soak', testTypeLabel: 'Resistência (soak)' };
    return null;
}

function applyPerfWizardAutoAdvance(wizardState, userMessage, data) {
    const msg      = (userMessage || '').trim();
    const msgLower = msg.toLowerCase();
    const msgNorm  = msgLower.replace(/\s+/g, ' ').trim();

    data.stateUpdate = data.stateUpdate || {};
    data.config = { ...wizardState.config, ...(data.config || {}) };
    data.config.steps = normalizePerfFlowSteps(
        data.config.steps != null ? data.config.steps : wizardState.config?.steps
    );

    let targetType = data.stateUpdate.targetType ?? wizardState.targetType;
    let testType   = data.stateUpdate.testType ?? wizardState.testType;
    let step       = data.stateUpdate.step ?? wizardState.step;

    const inferredType = inferPerfTestTypeFromMessage(msgNorm);
    if (inferredType && !testType) {
        testType = inferredType.testType;
        data.stateUpdate.testType = inferredType.testType;
        data.stateUpdate.testTypeLabel = inferredType.testTypeLabel;
    }

    if (msgLower === 'fluxo' || /^🗺️/.test(msg)) targetType = 'fluxo';
    if (msgLower === 'endpoint' || /^📡/.test(msg)) targetType = 'endpoint';
    if (targetType === 'flow') targetType = 'fluxo';

    const cfg       = data.config;
    const fluxoDone = targetType === 'fluxo' && isFluxoConfigComplete('fluxo', cfg);
    const hasLoad   = cfg.vus != null && String(cfg.vus) !== ''
        && !!(cfg.duration && String(cfg.duration).trim())
        && cfg.rampUp != null && String(cfg.rampUp) !== '';

    if (targetType === 'fluxo') {
        if (!testType) {
            if (fluxoDone) {
                step = 'TEST_TYPE';
                if (data.message && !/tipo de teste|carga|stress|spike|soak|load/i.test(data.message)) {
                    data.message += '\n\n**Próximo passo:** escolha o **tipo de teste** — diga **carga** (recomendado), **estresse**, **pico** ou **resistência** (soak).';
                }
            } else {
                step = 'CONFIG';
            }
        } else if (fluxoDone) {
            step = hasLoad ? 'READY' : 'LOAD';
            if (step === 'LOAD' && data.message && !/quantos usu|vus|simult|duração|ramp/i.test(data.message)) {
                data.message += '\n\nAgora a **carga**: informe **quantos VUs** (usuários simultâneos), **duração** (ex: 20s, 2m) e **ramp-up** / aquecimento (ex: 10s).';
            }
            if (step === 'READY' && data.message && !/gerar|script|confirm|bot(ã|a)o|próximo/i.test(data.message)) {
                data.message += '\n\n**Próximo passo:** use o botão **Gerar script k6** abaixo ou diga *sim, pode gerar o script k6 agora*.';
            }
        } else {
            step = 'CONFIG';
        }
    } else if (targetType === 'endpoint') {
        const endDone = isEndpointConfigComplete('endpoint', cfg);
        if (!testType && endDone) {
            step = 'TEST_TYPE';
        } else if (testType && endDone) {
            step = hasLoad ? 'READY' : 'LOAD';
            if (step === 'READY' && data.message && !/gerar|script|confirm|bot(ã|a)o|próximo/i.test(data.message)) {
                data.message += '\n\n**Próximo passo:** use o botão **Gerar script k6** abaixo ou diga *sim, pode gerar o script k6 agora*.';
            }
        } else if (testType && !endDone) {
            step = 'CONFIG';
        }
    }

    data.stateUpdate.targetType = targetType ?? data.stateUpdate.targetType;
    data.stateUpdate.testType   = testType ?? data.stateUpdate.testType;
    data.stateUpdate.step       = step;
}

function buildBrowserFlowScript(config) {
    const baseUrl = (config.url || '').trim();
    let steps     = normalizePerfFlowSteps(config.steps).slice();

    if (steps.length === 0 && baseUrl) {
        steps = [{ action: 'goto', url: baseUrl }];
    }

    const hasGoto = steps.some((s) => {
        const a = String(s.action || '').toLowerCase();
        return a === 'goto' || a === 'navigate';
    });
    if (!hasGoto && baseUrl) steps.unshift({ action: 'goto', url: baseUrl });

    const stages   = buildStagesForBrowser(config);
    const vus      = Number(config.vus) || 10;
    const bodyLines = steps.map((s, i) => emitBrowserStep(s, i, baseUrl)).join('\n');
    const stagesLiteral = JSON.stringify(stages);
    const commentTop =
        `// k6 browser — fluxo de usuário (Performance Tester AI)\n` +
        `// Cada VU abre um Chromium. ${vus} VUs simultâneos exigem bastante RAM e CPU.\n` +
        `// Stages (ramp-up → carga → ramp-down): ${stagesLiteral}\n`;

    return (
        `${commentTop}\n` +
        `import { browser } from 'k6/browser';\n` +
        `import { check } from 'k6';\n\n` +
        `export const options = {\n` +
        `  scenarios: {\n` +
        `    browser: {\n` +
        `      executor: 'ramping-vus',\n` +
        `      startVUs: 0,\n` +
        `      stages: ${stagesLiteral},\n` +
        `      gracefulRampDown: '30s',\n` +
        `      options: { browser: { type: 'chromium' } },\n` +
        `    },\n` +
        `  },\n` +
        `  thresholds: { checks: ['rate>0.85'] },\n` +
        `};\n\n` +
        `export default async function () {\n` +
        `  const page = await browser.newPage();\n` +
        `  try {\n` +
        `${bodyLines}\n` +
        `    check(true, { 'fluxo concluiu': (v) => v === true });\n` +
        `  } finally {\n` +
        `    await page.close();\n` +
        `  }\n` +
        `}\n`
    );
}

// ── Helper IA ─────────────────────────────────────────────────
async function callAI(openaiKey, messages, jsonMode = false) {
    if (!openaiKey) throw new Error('OPENAI_API_KEY não configurada.');
    const openai = new OpenAI({ apiKey: openaiKey });
    const opts = {
        model   : 'gpt-4o-mini',
        messages,
        temperature: 0.6,
    };
    if (jsonMode) opts.response_format = { type: 'json_object' };
    const res = await openai.chat.completions.create(opts);
    return res.choices[0].message.content;
}

// ═══════════════════════════════════════════════════════════════
//  SETUP DE ROTAS (sem requireAuth — versão standalone)
// ═══════════════════════════════════════════════════════════════
module.exports = function setupPerformanceRoutes(app) {

    log.info('BOOT', `Performance Lab pronto — diretório: ${PERF_DIR}`);

    // ── Página principal ─────────────────────────────────────────
    app.get('/', (_req, res) => {
        res.sendFile(path.join(__dirname, 'public', 'index.html'));
    });

    // ── Wizard chat ─────────────────────────────────────────────
    app.post('/api/perf/chat', async (req, res) => {
        const { message, history = [], wizardState = {} } = req.body || {};
        if (!message?.trim()) return res.status(400).json({ error: 'Mensagem vazia.' });

        log.ai('CHAT', `step=${BOLD}${wizardState.step || 'INIT'}${RESET}  msg="${message.slice(0, 60)}${message.length > 60 ? '…' : ''}"`);

        const systemPrompt = `Você é um assistente especialista em testes de performance. Guia o usuário pelo processo de configurar e executar testes com k6.

REGRAS:
- Sempre responda em português
- NUNCA use jargão técnico sem explicar de forma simples antes
- Seja conciso, amigável e proativo
- Quando o usuário não souber algo, sugira o valor mais comum

ESTADO ATUAL DO WIZARD: ${JSON.stringify(wizardState)}

FLUXO DE PASSOS (step):
- INIT: Perguntar se quer testar ENDPOINT (uma URL/API) ou FLUXO (caminho completo do usuário)
- TEST_TYPE: Perguntar tipo — load(carga), stress(estresse), spike(pico), soak(resistência)
- CONFIG:
    * Se targetType for "endpoint": coletar URL + método HTTP (GET, POST, etc.)
    * Se targetType for "fluxo": coletar URL inicial E os passos de interação.
- LOAD: Coletar VUs (usuários simultâneos), Duração e Ramp-up
- READY: Mostrar resumo completo e pedir confirmação para gerar script

OBRIGATÓRIO PARA FLUXO (targetType "fluxo"):
- Sempre que o usuário descrever cliques, digitação ou HTML de campos, preencha config.steps como ARRAY JSON de passos.
- Formato de cada elemento:
  * { "action": "goto", "url": "https://..." }
  * { "action": "fill", "selector": "CSS válido", "value": "texto" }
  * { "action": "click", "selector": "CSS válido" }
  * { "action": "wait", "ms": 1000 }

RESPONDA APENAS JSON no formato:
{
  "message": "resposta em português",
  "stateUpdate": { "step": "NOME_DO_PASSO", "targetType": null, "testType": null, "testTypeLabel": null },
  "config": { "url": null, "method": null, "vus": null, "duration": null, "rampUp": null, "steps": null },
  "action": "generate_script | null"
}`;

        try {
            const msgs = [
                { role: 'system', content: systemPrompt },
                ...history.slice(-12).map(h => ({ role: h.role, content: h.content })),
                { role: 'user', content: message },
            ];
            const t0   = Date.now();
            const raw  = await callAI(process.env.OPENAI_API_KEY, msgs, true);
            const data = JSON.parse(raw);
            if (data.config && data.config.steps != null) {
                data.config.steps = normalizePerfFlowSteps(data.config.steps);
            }
            applyPerfWizardAutoAdvance(wizardState, message, data);
            log.ai('CHAT', `IA respondeu em ${Date.now()-t0}ms  nextStep=${data.stateUpdate?.step || '—'}`);
            res.json(data);
        } catch(err) {
            log.error('CHAT', `Erro na IA: ${err.message}`);
            res.status(500).json({ error: err.message });
        }
    });

    // ── Geração de script k6 via IA ─────────────────────────────
    app.post('/api/perf/generate-script', async (req, res) => {
        const { config } = req.body || {};

        const rampUp   = config.rampUp   || '30s';
        const duration = config.duration || '1m';
        const vus      = config.vus      || 10;
        const isFlow   = config.targetType === 'fluxo' || config.targetType === 'flow';
        const flowSteps = normalizePerfFlowSteps(config.steps);

        log.ai('SCRIPT', `Gerando script k6 — alvo=${BOLD}${isFlow ? 'fluxo(browser)' : 'endpoint'}${RESET}  tipo=${config.testType||'load'}  vus=${vus}`);

        const stagesMap = {
            load  : `[{ duration: '${rampUp}', target: ${vus} }, { duration: '${duration}', target: ${vus} }, { duration: '${rampUp}', target: 0 }]`,
            stress: `[{ duration: '${rampUp}', target: Math.floor(${vus} * 0.5) }, { duration: '30s', target: ${vus} }, { duration: '30s', target: ${vus * 2} }, { duration: '${rampUp}', target: 0 }]`,
            spike : `[{ duration: '10s', target: 5 }, { duration: '${rampUp}', target: ${vus * 4} }, { duration: '10s', target: 5 }, { duration: '10s', target: 0 }]`,
            soak  : `[{ duration: '${rampUp}', target: ${vus} }, { duration: '${duration}', target: ${vus} }, { duration: '${rampUp}', target: 0 }]`,
        };
        const stages = stagesMap[config.testType] || stagesMap.load;

        const promptHttp = `Gere um script k6 completo para o seguinte teste de performance.

Tipo de teste: ${config.testType || 'load'} (${config.testTypeLabel || 'Carga'})
URL: ${config.url || 'https://example.com'}
Método HTTP: ${config.method || 'GET'}
VUs: ${vus}
Duração: ${duration}
Ramp-up: ${rampUp}
Stages obrigatórios: ${stages}

Requisitos:
1. Usar sintaxe moderna k6 (ESM: import http from 'k6/http')
2. Checks para status code e tempo de resposta
3. Thresholds: http_req_duration p(95)<500, http_req_failed rate<0.05
4. Usar EXATAMENTE os stages informados
5. sleep(1) entre iterações
6. Comentário no topo explicando o teste

RETORNE APENAS O CÓDIGO JAVASCRIPT, sem blocos de markdown, sem explicações.`;

        const promptFlowAi = `Gere um script k6 COMPLETO para teste de FLUXO no NAVEGADOR usando APENAS o módulo k6/browser.

Requisitos:
1. import { browser } from 'k6/browser';
2. import { check } from 'k6';
3. export const options com scenarios.browser: executor 'ramping-vus', startVUs: 0, stages EXATAMENTE: ${stages}, gracefulRampDown: '30s', options.browser.type 'chromium'
4. export default async function () { const page = await browser.newPage(); try { ... } finally { await page.close(); } }
5. thresholds: { checks: ['rate>0.85'] }

URL base: ${config.url || 'https://example.com'}
Passos: ${JSON.stringify(flowSteps.length ? flowSteps : [{ action: 'goto', url: config.url || 'https://example.com' }])}

RETORNE APENAS O CÓDIGO JAVASCRIPT, sem markdown, sem explicações.`;

        try {
            const t0 = Date.now();
            let script;

            if (isFlow && flowSteps.length > 0) {
                script = buildBrowserFlowScript(config);
                log.ok('SCRIPT', `k6/browser gerado (template) — ${flowSteps.length} passo(s)`);
            } else {
                const prompt = isFlow ? promptFlowAi : promptHttp;
                const msgs   = [{ role: 'user', content: prompt }];
                script = await callAI(process.env.OPENAI_API_KEY, msgs, false);
                script = script
                    .replace(/^```(?:javascript|js)?\n?/gm, '')
                    .replace(/```\s*$/gm, '')
                    .trim();
            }

            const testId     = Date.now().toString();
            const scriptPath = path.join(PERF_DIR, 'scripts', `${testId}.js`);
            fs.writeFileSync(scriptPath, script, 'utf8');

            const runToken = createRunToken(testId);
            log.ok('SCRIPT', `Script gerado em ${Date.now()-t0}ms — testId=${BOLD}${testId}${RESET}`);
            if (vus >= 1000) log.warn('SCRIPT', `⚠️  ALTO VU: ${vus} VUs configurados.`);
            res.json({ testId, script, runToken, highVU: vus >= 1000 });
        } catch(err) {
            log.error('SCRIPT', `Erro ao gerar script: ${err.message}`);
            res.status(500).json({ error: err.message });
        }
    });

    // ── Execução com SSE ─────────────────────────────────────────
    app.get('/api/perf/run', (req, res) => {
        res.setHeader('Content-Type', 'text/event-stream');
        res.setHeader('Cache-Control', 'no-cache, no-transform');
        res.setHeader('Connection', 'keep-alive');
        res.setHeader('X-Accel-Buffering', 'no');
        res.flushHeaders();

        const { testId, token } = req.query;

        if (!testId || testId === 'null' || testId === 'undefined') {
            res.write(`data: ${JSON.stringify({ type: 'error', message: 'ID do teste inválido. Gere o script primeiro.' })}\n\n`);
            return res.end();
        }

        // Standalone: aceita token de execução OU permite sem token (localhost)
        const viaToken = validateRunToken(token, testId);
        if (!viaToken && process.env.REQUIRE_TOKEN === 'true') {
            res.write(`data: ${JSON.stringify({ type: 'error', message: 'Token inválido. Gere o script novamente.' })}\n\n`);
            return res.end();
        }

        const scriptPath  = path.join(PERF_DIR, 'scripts', `${testId}.js`);
        const resultsFile = path.join(PERF_DIR, 'results', `${testId}.ndjson`);

        if (!fs.existsSync(scriptPath)) {
            res.write(`data: ${JSON.stringify({ type: 'error', message: 'Script não encontrado. Gere o script novamente.' })}\n\n`);
            return res.end();
        }

        _perfSSEClients.add(res);
        req.on('close', () => {
            _perfSSEClients.delete(res);
            log.info('SSE', `Cliente desconectado — restantes: ${_perfSSEClients.size}`);
        });
        log.info('SSE', `Cliente conectado — total: ${_perfSSEClients.size}  testId=${testId}`);
        try { res.write(`data: ${JSON.stringify({ type: 'connected', testId })}\n\n`); } catch(e) {}

        if (_perfProc) {
            log.warn('SSE', 'Processo k6 já em andamento');
            broadcast({ type: 'already_running', testId });
            return;
        }

        broadcast({ type: 'start', testId });
        log.ok('RUN', `▶ Iniciando k6 — script: ${scriptPath}`);
        if (fs.existsSync(resultsFile)) fs.unlinkSync(resultsFile);

        _perfProc = spawn('k6', ['run', '--out', `json=${resultsFile}`, scriptPath], {
            env: { ...process.env, NO_COLOR: '1' },
        });

        const _runSt = initRunState();
        let startTime        = Date.now();
        let lastNarratorCall = 0;
        let prevMetrics      = null;
        let narratorCount    = 0;
        let _logLinesThisSec = 0;
        let _logSecBucket    = Math.floor(Date.now() / 1000);
        const LOG_RATE_LIMIT = 5;

        const _maxRunTimer = setTimeout(() => {
            if (_perfProc) {
                log.warn('RUN', `⏰ Timeout de segurança atingido — encerrando k6`);
                _perfProc.kill('SIGTERM');
                setTimeout(() => { if (_perfProc) { _perfProc.kill('SIGKILL'); _perfProc = null; } }, 5000);
            }
        }, MAX_RUN_MS);

        async function runNarrator(currentMetrics) {
            if (!process.env.OPENAI_API_KEY) return;
            if (!currentMetrics || currentMetrics.totalReqs < 2) return;

            const elapsed = currentMetrics.elapsed || 0;
            const isFirst = narratorCount === 0;
            const errSpike  = prevMetrics && currentMetrics.errorRate  > prevMetrics.errorRate  + 5;
            const latSpike  = prevMetrics && currentMetrics.latency?.avg > (prevMetrics.latency?.avg || 0) * 1.5 && currentMetrics.latency?.avg > 300;
            const hasAnomaly = errSpike || latSpike;

            const now = Date.now();
            if (!hasAnomaly && !isFirst && now - lastNarratorCall < 15000) return;
            lastNarratorCall = now;
            narratorCount++;

            const prompt = `Você é um narrador de testes de performance em tempo real. Analise as métricas atuais e escreva UMA frase curta (máximo 2 frases) em português, sem termos técnicos, descrevendo o que está acontecendo agora.

Métricas (${elapsed}s decorridos): Usuários ativos: ${currentMetrics.currentVUs}, Latência média: ${Math.round(currentMetrics.latency?.avg || 0)}ms, Reqs/seg: ${currentMetrics.currentRPS}, Taxa de erro: ${(currentMetrics.errorRate || 0).toFixed(1)}%, Total: ${currentMetrics.totalReqs}
${hasAnomaly ? 'ALERTA: mudança brusca detectada!' : ''}
${isFirst ? 'Primeira observação — apresente o início.' : ''}

Responda APENAS com o texto, sem JSON.`;

            try {
                const openai = new OpenAI({ apiKey: process.env.OPENAI_API_KEY });
                const completion = await openai.chat.completions.create({
                    model: 'gpt-4o-mini', messages: [{ role: 'user', content: prompt }],
                    max_tokens: 120, temperature: 0.7,
                });
                const text = completion.choices[0].message.content?.trim();
                if (text) broadcast({ type: 'ai_comment', text, anomaly: hasAnomaly });
            } catch(e) { log.warn('NARRATOR', `Falha: ${e.message}`); }
        }

        function sendLogLine(text, warn = false) {
            const sec = Math.floor(Date.now() / 1000);
            if (sec !== _logSecBucket) { _logSecBucket = sec; _logLinesThisSec = 0; }
            if (_logLinesThisSec >= LOG_RATE_LIMIT) return;
            _logLinesThisSec++;
            broadcast({ type: 'log', text, warn });
        }

        _perfProc.stdout.on('data', data => {
            data.toString().split('\n').filter(l => l.trim()).forEach(line => { log.k6(line); sendLogLine(line); });
        });
        _perfProc.stderr.on('data', data => {
            data.toString().split('\n').filter(l => l.trim()).forEach(line => { log.k6(line); sendLogLine(line, true); });
        });

        let lastMetricLog = 0;
        const metricsInterval = setInterval(async () => {
            try {
                readNewLines(resultsFile, _runSt);
                const metrics = computeMetrics(_runSt, Math.floor((Date.now() - startTime) / 1000));
                broadcast({ type: 'metrics', data: metrics });
                if (Date.now() - lastMetricLog >= 5000) {
                    lastMetricLog = Date.now();
                    log.metric('METRICS', `${metrics.elapsed}s | VUs=${metrics.currentVUs} | reqs=${metrics.totalReqs} | p95=${Math.round(metrics.latency?.p95||0)}ms | erros=${(metrics.errorRate||0).toFixed(1)}%`);
                }
                runNarrator(metrics).catch(() => {});
                prevMetrics = { ...metrics };
            } catch(e) { log.warn('METRICS', `Erro: ${e.message}`); }
        }, 1000);

        let spawnErrored = false;
        _perfProc.on('error', err => {
            spawnErrored = true;
            clearInterval(metricsInterval); clearTimeout(_maxRunTimer); _perfProc = null;
            broadcast({ type: 'error', message: `Não foi possível iniciar o k6 (${err.message}). Verifique se o k6 está instalado e no PATH.` });
        });

        _perfProc.on('close', code => {
            clearInterval(metricsInterval); clearTimeout(_maxRunTimer); _perfProc = null;
            if (spawnErrored) return;
            let finalMetrics = null;
            try {
                readNewLines(resultsFile, _runSt);
                finalMetrics = computeMetrics(_runSt, Math.floor((Date.now() - startTime) / 1000));
            } catch(e) {}
            const totalTime = Math.floor((Date.now() - startTime) / 1000);
            log.ok('RUN', `${code === 0 ? '✅' : '❌'} k6 finalizado — código=${code}  duração=${totalTime}s`);
            broadcast({ type: 'done', code, metrics: finalMetrics, testId });
        });
    });

    // ── Cancelar ────────────────────────────────────────────────
    app.post('/api/perf/cancel', (_req, res) => {
        if (_perfProc) {
            const proc = _perfProc;
            proc.kill('SIGTERM');
            const killTimer = setTimeout(() => { try { proc.kill('SIGKILL'); } catch(_) {} }, 5000);
            proc.once('close', () => clearTimeout(killTimer));
            _perfProc = null;
        }
        broadcast({ type: 'cancelled' });
        res.json({ ok: true });
    });

    // ── Validação do script pela IA ──────────────────────────────
    app.post('/api/perf/validate-script', async (req, res) => {
        const { script, config } = req.body || {};
        if (!script) return res.status(400).json({ error: 'Script vazio.' });

        const prompt = `Você é um especialista em k6. Revise o script abaixo e identifique problemas ANTES de executar.

URL alvo: ${config?.url || 'N/A'} | Tipo: ${config?.testType || 'load'} | VUs: ${config?.vus || 10}

SCRIPT:
\`\`\`javascript
${script.slice(0, 3000)}
\`\`\`

Use "blockers" APENAS para: erros de sintaxe JavaScript, URL completamente inválida, import de módulo k6 inexistente.
Use "warnings" para sugestões não-críticas. Se não houver erros reais, deixe "blockers": [] vazio.

Retorne JSON: { "ok": true|false, "warnings": ["..."], "blockers": ["..."], "tip": "..." }`;

        try {
            const raw  = await callAI(process.env.OPENAI_API_KEY, [{ role: 'user', content: prompt }], true);
            res.json(JSON.parse(raw));
        } catch(err) {
            res.json({ ok: true, warnings: [], blockers: [], tip: null });
        }
    });

    // ── Sugestão de carga ─────────────────────────────────────────
    app.post('/api/perf/suggest-load', async (req, res) => {
        const { url, testType, targetType } = req.body || {};
        const prompt = `Especialista em performance. Baseado na URL e tipo de teste, sugira valores de carga realistas e conservadores.

URL: ${url || 'N/A'} | Tipo: ${testType || 'load'} | Alvo: ${targetType || 'endpoint'}

Retorne JSON: { "vus": número, "duration": "string", "rampUp": "string", "justification": "1 frase em português" }`;

        try {
            const raw = await callAI(process.env.OPENAI_API_KEY, [{ role: 'user', content: prompt }], true);
            res.json(JSON.parse(raw));
        } catch(err) {
            res.json({ vus: 10, duration: '2m', rampUp: '30s', justification: 'Valores padrão para um primeiro teste.' });
        }
    });

    // ── Análise de resultados com IA ─────────────────────────────
    app.post('/api/perf/analyze', async (req, res) => {
        const { metrics, config } = req.body || {};

        const prompt = `Você é um Engenheiro de Performance Sênior. Analise estes resultados de teste k6.

CONFIGURAÇÃO: Tipo=${config?.testType||'load'} | URL=${config?.url||'N/A'} | VUs=${config?.vus||'N/A'} | Duração=${config?.duration||'N/A'}
MÉTRICAS: Total=${metrics?.totalReqs||0} | Falhas=${metrics?.failedReqs||0} | Erro=${(metrics?.errorRate||0).toFixed(2)}% | Avg=${(metrics?.latency?.avg||0).toFixed(0)}ms | p95=${(metrics?.latency?.p95||0).toFixed(0)}ms | p99=${(metrics?.latency?.p99||0).toFixed(0)}ms | Max=${(metrics?.latency?.max||0).toFixed(0)}ms | MaxVUs=${metrics?.maxVUs||0} | Duração=${metrics?.elapsed||0}s

Retorne APENAS JSON:
{
  "status": "saudavel | atencao | critico",
  "score": 0-100,
  "summary": "resumo em 1 frase simples",
  "simpleAnalysis": "análise para leigo em 3-4 frases",
  "technicalAnalysis": "análise técnica detalhada",
  "issues": ["problema 1", "problema 2"],
  "recommendations": ["recomendação 1", "recomendação 2"],
  "highlights": ["ponto positivo 1", "ponto positivo 2"]
}`;

        try {
            const raw = await callAI(process.env.OPENAI_API_KEY, [{ role: 'user', content: prompt }], true);
            res.json(JSON.parse(raw));
        } catch(err) {
            res.status(500).json({ error: err.message });
        }
    });

    // ── Salvar / listar / carregar / deletar / rerun testes ──────
    app.post('/api/perf/save', (req, res) => {
        const { name, testId, config, script, lastMetrics } = req.body || {};
        const saveId = Date.now().toString();
        const saveData = { id: saveId, name: name || `Teste ${new Date().toLocaleDateString('pt-BR')}`, testId, config, script, lastMetrics: lastMetrics || null, createdAt: new Date().toISOString(), lastRun: new Date().toISOString() };
        fs.writeFileSync(path.join(PERF_DIR, 'saved', `${saveId}.json`), JSON.stringify(saveData, null, 2));
        log.ok('SAVE', `Teste "${saveData.name}" salvo — id=${saveId}`);
        res.json({ ok: true, saveId });
    });

    app.get('/api/perf/list', (_req, res) => {
        const dir   = path.join(PERF_DIR, 'saved');
        const files = fs.readdirSync(dir).filter(f => f.endsWith('.json'));
        const tests = files.map(f => { try { return JSON.parse(fs.readFileSync(path.join(dir, f), 'utf8')); } catch(e) { return null; } }).filter(Boolean).sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
        res.json(tests);
    });

    app.get('/api/perf/load/:id', (req, res) => {
        const f = path.join(PERF_DIR, 'saved', `${req.params.id}.json`);
        if (!fs.existsSync(f)) return res.status(404).json({ error: 'Não encontrado.' });
        res.json(JSON.parse(fs.readFileSync(f, 'utf8')));
    });

    app.delete('/api/perf/delete/:id', (req, res) => {
        const f = path.join(PERF_DIR, 'saved', `${req.params.id}.json`);
        if (fs.existsSync(f)) fs.unlinkSync(f);
        res.json({ ok: true });
    });

    app.get('/api/perf/search', (req, res) => {
        const { q, type } = req.query;
        const dir   = path.join(PERF_DIR, 'saved');
        let tests = fs.readdirSync(dir).filter(f => f.endsWith('.json'))
            .map(f => { try { return JSON.parse(fs.readFileSync(path.join(dir, f), 'utf8')); } catch(e) { return null; } })
            .filter(Boolean).sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
        if (q) tests = tests.filter(t => t.name?.toLowerCase().includes(q.toLowerCase()));
        if (type) tests = tests.filter(t => t.config?.testType === type);
        res.json(tests);
    });

    app.post('/api/perf/rerun/:id', (req, res) => {
        const f = path.join(PERF_DIR, 'saved', `${req.params.id}.json`);
        if (!fs.existsSync(f)) return res.status(404).json({ error: 'Não encontrado.' });
        const saved  = JSON.parse(fs.readFileSync(f, 'utf8'));
        const testId = Date.now().toString();
        fs.writeFileSync(path.join(PERF_DIR, 'scripts', `${testId}.js`), saved.script || '// script vazio', 'utf8');
        const runToken = createRunToken(testId);
        res.json({ testId, config: saved.config, script: saved.script, runToken });
    });
};
