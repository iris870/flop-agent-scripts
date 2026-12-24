#!/usr/bin/env node
/**
 * FLOP testnet 本机单钱包自动循环（阿酷本机，VPN TUN 模式）
 *
 * 逻辑对齐云服务器 flop_supervisor.py，但单钱包 + 本地跑：
 *   监控领水(pendingGrants+health 门) -> 监控gas(结算对账) -> 自动结算 -> 24h 冷却循环
 *
 * 运行前提：
 *   1. flop CLI 0.11.1（升级脚本 upgrade_flop.bat 已跑）
 *   2. VPN TUN 模式（出站 IP <vpn-ip-redacted>）
 *   3. 钱包文件在 %USERPROFILE%\flop\（wallet.json + .passwd + address.txt）
 *
 * 运行：node flop_loop.js          （前台，看日志）
 *       或用任务计划/开机自启常驻（跑通后再接）
 *
 * 关键坑（本机同样适用）：
 *   - Node 进程退出码恒 134（SIGABRT），禁按退出码判失败，读 stdout+stderr
 *   - flop --json 成功走 stdout、失败走 stderr，两个都要读
 *   - 领水成功响应无 ok 字段，判 status==200 且 tx_hash
 *   - runtime 每次升级打挂旧 CLI，启动先查 version>=0.11.1
 *   - 矿工地址 48 字符 SS58，禁截断
 */
'use strict';

const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { spawnSync } = require('child_process');

// ---- 配置 ----
const HOME = process.env.USERPROFILE || os.homedir();
const WORK = path.join(HOME, 'flop');
const FLOP_BIN = path.join(HOME, '.local', 'share', 'flop-cli', '0.11.1', 'node_modules', '.bin', 'flop.cmd');
const NODE_DIR = path.join(HOME, 'node22');
const NODE_EXE = path.join(NODE_DIR, 'node.exe');
const CLI_JS = path.join(HOME, '.local', 'share', 'flop-cli', '0.11.1', 'node_modules', '@flop-labs', 'cli', 'dist', 'cli.js');

const NETWORK = 'testnet';
const MODEL = 'qwen/qwen3-14b';
const MAX_TOKENS = '2048';
// 新代金券公式（12-16）：voucher = min(escrow, G_n x 2e-8)。"Reply OK." 8 token ~324 G_n 纯烧钱。
// 改真实长输入+长输出任务，G_n 提到 ~9 万量级。escrow 仍锁矿工报价 minEscrow（最低 0.45 档）。
const PROMPT = `你是一名资深的大模型推理系统工程师。请仔细阅读下面的技术文档，然后完成三项任务：
1) 逐段总结：用 2-3 句话准确概括每一段的核心内容；
2) 提炼要点：列出 10 条关键结论，每条一句话；
3) 综合评析：分析文中方案的优点、局限与适用场景，给出你的专业判断。

【技术文档】
自回归大语言模型的推理服务是一个显存带宽受限（memory-bound）的计算过程。在解码阶段，模型每生成一个 token 都需要将全部权重从显存读取一次，因此单 token 的生成时间下限近似等于权重大小除以显存带宽，而非由峰值算力决定。以 32B 参数、FP8 量化（权重约 32GB）的模型为例，在显存带宽 1935 GB/s 的 A100 上，理论上限约为 60 token/s，而实际受 kernel 效率影响通常只有 40 到 50 token/s。
权重量化是压缩模型体积、缓解带宽瓶颈的主要手段。INT8 与 FP8 量化将每个权重从 16 位压缩到 8 位，内存占用减半，理论吞吐翻倍。但量化会引入舍入误差：FP8 采用浮点表示，包含 4 位指数与 3 位尾数，相比 INT8 具有更宽的动态范围，对激活值中的异常值更鲁棒，因此成为 Hopper 与 Blackwell 架构的原生支持格式。
并非所有硬件都原生支持 FP8 张量核。Ampere 架构的 A100 与 Ada 架构的 RTX 40 系列缺乏原生 FP8 GEMM kernel，只能通过 Marlin 等解量化方案在 BF16 精度下逐层反量化后再计算。这一过程使每步解码都多出一道反量化开销，实测会让 compute-heavy 负载的吞吐显著下降，甚至抵消权重量化带来的带宽收益。
因此生产环境选型需综合权衡模型规模、显存带宽、量化格式的原生支持与解码延迟预算。对于自回归服务，显存带宽（HBM 优于 GDDR6）与 FP8 原生 kernel 支持，是比峰值算力更关键的决定因素。
批处理能够在吞吐与延迟之间取得平衡：将并发请求的预填充阶段合并为矩阵乘以充分利用张量核；解码阶段则受带宽限制，并发请求共享带宽、各自的延迟随并发数线性摊薄。因此合理的并发数取决于单会话延迟预算与总吞吐目标的折中。
在生产实践中，KV cache 的显存占用常成为隐藏瓶颈：长上下文请求的 KV 缓存随序列长度线性增长，若不设上限会迅速挤占权重所需显存。通过限制最大序列长度、启用前缀缓存与量化 KV cache，可在长上下文服务场景下显著提升并发能力。`;

const INDEXER = 'https://mailbox.testnet.flop.network';
const DIRECTORY = 'http://19de86g6ehfgldkkda4064igi4.ingress.cpu.dal.aes.akash.pub/v1/directory/miners?ok=1';
const FAUCET_LIMITS = 'https://faucet.flop.network/limits';
const FAUCET_HEALTH = 'https://faucet.flop.network/health';
const VOUCHER_LOOKUP = 'https://live.138-201-203-184.sslip.io/api/lookup';  // 第三方只读页，读公共 RPC 的 voucher 余额

const FLOP_UNIT = 10n ** 18n;

const PG_THRESHOLD = 25;      // pendingGrants < 25 才领水
const INDEXER_LAG_MAX = 5;
const GOOD_MIN_RATE = 0.6;
const MIN_SETTLED_REGULAR = 100; // 常规 settled 样本量地板（12-20 与服务器同步）：sr 高但 settled<100 的伪好矿工剔除
const MIN_ESCROW_FLOOR = 0.45;  // offer minEscrow 下限（12-20 与服务器同步 0.5→0.45）：0.45~0.49 档有高质量矿工，0.5 一刀切误伤导致候选枯竭；<0.45 促销矿工(0.1/0.25/0.4)容量满/timeout 仍剔除
const MAX_ESCROW = 1.5;   // 矿工 minEscrow 上限（12-24 与服务器同步）：凭证=min(escrow,G_n×2e-8)，escrow 从不钳制凭证，锁越多越亏；1.5 覆盖低档主流矿工，排除 1.5~3.0 高锁档
const GN_FACTOR = 2e-8;   // 凭证公式（12-16）：voucher(FLOP)=G_n×2e-8，反算 G_n=voucher_delta/2e-8
const MIN_INFER_BAL = 0.9;     // 【已废弃为绝对下限参考，实际用 minInferBalDynamic()】旧固定底数：fee 低时 0.9 合理，但 fee 100x 时 curFeeMargin 封顶 1.25，余额 1.67 钱包被 0.9 放行却预算 0.42<0.45 确定性无候选空转
const FEE_MARGIN = 0.65;       // 结算手续费缓冲【静态兜底】，动态值 = fee×0.012（见 FEE_MARGIN_MIN/MAX）
const FEE_MARGIN_MIN = 0.2;    // 动态下限
const FEE_MARGIN_MAX = 1.25;  // 动态上限（12-19 0.65→1.25，与服务器同步）：fee 80x 时 est_open_fee=0.96，0.65 封顶会低估手续费、预算多算 0.31，边缘钱包 FundsUnavailable 烧手续费；封顶到 80x×0.012=0.96 留余量
let curFeeMargin = FEE_MARGIN; // 运行时动态手续费（慢采样刷新）
let curFeeMult = null;         // 运行时 fee 倍数（慢采样刷新，fee>90x 拥堵降频用）
const POLL = 15;              // 主循环 tick 秒
const SLOW = 300;             // 矿工慢采样
const BAL_INTERVAL = 120;     // 余额查询间隔
const PG_INTERVAL = 60;       // pendingGrants 采样间隔（高频打 /limits 会被限流）
const HEALTH_INTERVAL = 300;  // /health 采样间隔（/health 高频会被 Cloudflare 429，必须慢）
const FAUCET_CD = 86400;      // 地址领水冷却 24h
const FAUCET_BUSY_BACKOFF = 600;  // 503 busy 后退避 10 分钟（防 retry-in-loop 触发 ban）
const SETTLE_CD = 3600;       // 结算冷却 1h
const OFFER_CONTEND_COOLDOWN = 120;   // OfferNonceUsed 矿工冷却（2 分钟）：offer nonce 已死，等矿工挂新 offer
const CAPACITY_FULL_COOLDOWN = 900;   // MinerCapacityFullyReserved 矿工冷却（15 分钟）：容量满，反复撞只白烧手续费
const OPEN_UNKNOWN_COOLDOWN = 900;    // "offer open outcome unknown" 矿工冷却（15 分钟）：open tx 结果未知，等 finality 后余额判真
const FEE_CONGESTION_FAIL_BACKOFF = 600;  // fee>90x 拥堵期失败退避（10 分钟）：最高手续费档反复撞竞态白烧，降频减少烧钱
const FEE_HALT_THRESHOLD = 90;      // 高 fee 硬停（12-24 P0 与服务器同步）：单轮 voucher 0.0024 << open fee 1.2，fee>=此值正期望为负，停单止损
const SETTLING_CHECK_AFTER = 2700;  // settling 回查等待：timeout 锁 escrow 后 maxDuration 1200 块(≈40min)内必有结局，45min 后回查确认 settled/refunded/锁死
const SETTLING_MAX_RECHECK = 6;     // settling 回查最多重挂次数（voucher/余额查询失败无法判时，超限清标记降级人工核实）
const FIRST_RUN_MIN_RATE = 0.65;    // 首笔严格门槛：settle_rate 下限（严于常规 GOOD_MIN_RATE=0.6，voucher=0 钱包首笔选烂矿工=必死）
const FIRST_RUN_MIN_SETTLED = 1500; // 首笔严格门槛：24h settled 下限（高活跃矿工）

// ---- chatStarter 领水（首笔独立池，2captcha 过 Turnstile）----
const GENESIS = '0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800';
const FAUCET = 'https://faucet.flop.network';
const CLAIM_PATH = FAUCET + '/v1/testnet/agent-claims';
const SITEKEY = '0x4AAAAAAGa3ZHHfKvVDoq-H';
const TURNSTILE_ACTION = 'chat_starter';
const TURNSTILE_PAGE = 'https://starter-check.flop.network/';
const UA = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120.0 Safari/537.36';
const REFILL_MIN_WAIT = 30;   // refill 最小等待（honor retry_after）

const CLI_NM = path.join(HOME, '.local', 'share', 'flop-cli', '0.11.1', 'node_modules');

const LOGF = path.join(WORK, 'flop_loop.log');
const STATEF = path.join(WORK, 'flop_loop_state.json');
const RESULTF = path.join(WORK, 'flop_loop_result.json');
const TGCFG = path.join(WORK, 'tg.txt');   // 本机 TG 凭证（TOKEN= / CHAT_ID= 两行，用户自己放）

let WALLET_ADDR = '';
let KEY_PW = '';
let TG_TOKEN = '';
let TG_CHAT = '';
let MNEMONIC = '';

// @polkadot（绝对路径 require；package type:module 但 exports.require 指向 cjs）
let polkadot = null;
try {
  polkadot = {
    uc: require(path.join(CLI_NM, '@polkadot', 'util-crypto')),
    kr: require(path.join(CLI_NM, '@polkadot', 'keyring')),
    ut: require(path.join(CLI_NM, '@polkadot', 'util')),
    api: require(path.join(CLI_NM, '@polkadot', 'api')),
  };
} catch (e) { polkadot = null; }
let pair = null;

// ---- 工具 ----
function log(msg) {
  const line = `[${new Date().toISOString().slice(0, 19).replace('T', ' ')}] ${msg}`;
  console.log(line);
  try { fs.appendFileSync(LOGF, line + '\n'); } catch (e) {}
}

function loadTg() {
  try {
    for (const line of fs.readFileSync(TGCFG, 'utf8').split(/\r?\n/)) {
      const l = line.trim();
      if (l.startsWith('TOKEN=')) TG_TOKEN = l.slice(6);
      else if (l.startsWith('CHAT_ID=')) TG_CHAT = l.slice(8);
    }
  } catch (e) {}
  return TG_TOKEN && TG_CHAT;
}

async function tgNotify(text) {
  if (!loadTg()) return false;   // 无 tg.txt 就静默跳过（不报错刷屏）
  try {
    await fetch(`https://api.telegram.org/bot${TG_TOKEN}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: TG_CHAT, text }),
    });
    return true;
  } catch (e) {
    log(`TG 推送失败: ${e.message}`);
    return false;
  }
}

function loadState() {
  try { return JSON.parse(fs.readFileSync(STATEF, 'utf8')); } catch (e) { return {}; }
}
function saveState(s) {
  try { fs.writeFileSync(STATEF, JSON.stringify(s, null, 2)); } catch (e) {}
}

async function httpJson(url, timeoutMs = 20000) {
  // 503 数据源抖动重试：mailbox session-offers / 目录 API 偶发 503 导致「无可用矿工」，
  // 对齐服务器 supervisor 的 _http_json_retry（重试 3 次 + backoff），别一次 503 就判无矿工。
  let lastErr = null;
  for (let attempt = 1; attempt <= 3; attempt++) {
    const ctrl = new AbortController();
    const t = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const r = await fetch(url, { signal: ctrl.signal, headers: { 'User-Agent': 'flop-loop/1.0' } });
      clearTimeout(t);
      if (r.ok) return await r.json();
      lastErr = `HTTP ${r.status}`;
      if (r.status < 500) { log(`${lastErr} ${url}`); return null; }  // 4xx 永久错误，不重试
    } catch (e) {
      clearTimeout(t);
      lastErr = `HTTP fail: ${e.message}`;
    }
    if (attempt < 3) await new Promise(r => setTimeout(r, 2000 * attempt));  // 2s / 4s backoff
  }
  log(`${lastErr} ${url} (重试 3 次仍失败)`);
  return null;
}

// 跑 flop CLI，返回解析后的 JSON 或 {_raw}。禁按退出码判失败。
// 直接用 node22 的 node.exe 跑 cli.js（数组参数，无 shell），避开中文路径 + flop.cmd 的 GBK 编码坑。
function runFlop(args, timeoutMs = 120000) {
  const env = Object.assign({}, process.env, { FLOP_KEY_PASSWORD: KEY_PW });
  let r;
  try {
    r = spawnSync(NODE_EXE, [CLI_JS, ...args], {
      env, timeout: timeoutMs, encoding: 'utf8', windowsHide: true,
    });
  } catch (e) {
    return { _raw: `spawn error: ${e.message}` };
  }
  if (r.error && r.error.code === 'ETIMEDOUT') {
    return { _raw: `timeout>${timeoutMs}ms` };
  }
  const blob = ((r.stdout || '') + '\n' + (r.stderr || ''));
  const lines = blob.split(/\r?\n/).filter(l =>
    !l.includes('RPC-CORE') && !l.includes('dumped core') && !l.includes('Aborted'));
  const text = lines.join('\n');
  const s = text.indexOf('{'), e = text.lastIndexOf('}');
  if (s === -1 || e <= s) return { _raw: text.slice(-400) };
  try { return JSON.parse(text.slice(s, e + 1)); } catch (err) { return { _raw: text.slice(-400) }; }
}

// ---- 数据采样 ----
function checkVersion() {
  // --version 输出纯文本（非 JSON），单独处理
  let r;
  try {
    r = spawnSync(NODE_EXE, [CLI_JS, '--version'], { encoding: 'utf8', windowsHide: true, timeout: 60000 });
  } catch (e) {
    log(`version 检查失败: ${e.message}`);
    return false;
  }
  if (r.error && r.error.code === 'ETIMEDOUT') {
    log('version 检查超时 60s（flop --version 卡住）');
    return false;
  }
  const out = ((r.stdout || '') + (r.stderr || '')).trim();
  log(`flop --version => ${out}`);
  return out.includes('0.11.1');
}

function checkBalance() {
  const r = runFlop(['--network', NETWORK, '--keystore', path.join(WORK, 'wallet.json'),
    '--password-env', 'FLOP_KEY_PASSWORD', '--rpc-timeout', '60000',
    'balance', WALLET_ADDR, '--json'], 120000);
  if (r._raw || typeof r.free === 'undefined') return null;
  return {
    free: BigInt(r.free),
    reserved: BigInt(r.reserved || '0'),
    total: BigInt(r.total || '0'),
  };
}

async function asyncPendingGrants() {
  const d = await httpJson(FAUCET_LIMITS, 20000);
  if (!d) return null;
  try { return parseInt(d.faucet.pendingGrants, 10); } catch (e) { return null; }
}

async function asyncHealth() {
  return await httpJson(FAUCET_HEALTH, 20000);
}

// 查链上 nextFeeMultiplier → 换算 open 手续费（FLOP）。失败返回 null。
async function fetchFee() {
  if (!polkadot || !polkadot.api) return null;
  try {
    const { ApiPromise, WsProvider } = polkadot.api;
    const api = await ApiPromise.create({ provider: new WsProvider('wss://testnet.flop.network'), noInitWarn: true });
    const m = await api.query.transactionPayment.nextFeeMultiplier();
    const mult = Number(m.toString()) / 1e18;
    await api.disconnect();
    return { multiplier: mult, est_open_fee: mult * 0.012 };
  } catch (e) {
    return null;
  }
}

async function fetchVouchers(addr) {
  const d = await httpJson(`${VOUCHER_LOOKUP}?address=${addr}`, 20000);
  if (!d || !d.vouchers) return null;
  return { agent: d.vouchers.agent, miner_inference: d.vouchers.miner_inference };
}

function claimGate(health) {
  if (!health) return { pass: false, reason: 'health_unreachable' };
  if (health.ready !== true) return { pass: false, reason: 'faucet_not_ready' };
  const deps = health.dependencies || {};
  if (!(deps.signer && deps.signer.ok === true)) return { pass: false, reason: 'signing_held' };
  const idx = deps.indexer || {};
  const lag = (idx.details || {}).lagBlocks;
  if (lag === undefined || lag > INDEXER_LAG_MAX) return { pass: false, reason: `indexer_lag=${lag}` };
  const status = (((deps.funding || {}).faucet) || {}).status;
  if (status && status !== 'open') return { pass: false, reason: `faucet_status=${status}` };
  return { pass: true, reason: 'ok' };
}

async function fetchMiners() {
  const dir = await httpJson(DIRECTORY, 30000);
  if (!dir) return [];
  const dirMap = {};
  for (const m of (dir.miners || [])) {
    const s = m.sessions_24h || {};
    dirMap[m.miner || ''] = {
      settle_rate: s.settle_rate || 0,
      settled: s.settled || 0,
      timed_out: s.timed_out || 0,
      model: m.model || '',
      endpoint: m.endpoint || '',
      busy: m.busy || false,
      stale_ad: m.stale_ad || false,
      latency_ms: m.latency_ms || 9999,
    };
  }
  const offers = {};
  let offset = 0;
  let failStreak = 0;   // 连续失败页计数（mailbox 时段性 503，跳过失败页继续拉后续页）
  while (offset <= 3000) {
    const o = await httpJson(`${INDEXER}/api/session-offers?limit=100&offset=${offset}`, 30000);
    if (!o) {
      failStreak++;
      if (failStreak >= 15) { log(`mailbox 连续 ${failStreak} 页失败，放弃本轮 offer 拉取（已攒 ${Object.keys(offers).length} 个）`); break; }
      offset += 100;
      continue;   // 跳过失败页，继续拉后续页（别因一页 503 丢掉全部 offer）
    }
    failStreak = 0;
    const rows = o.data || [];
    if (!rows.length) break;
    for (const r of rows) {
      const of = r.offer;
      const addr = of.miner;
      const esc = Number(of.minEscrow) / 1e18;
      if (!(addr in offers) || esc < offers[addr][0]) {
        offers[addr] = [esc, of.modelHash || '', of.precision || 2];
      }
    }
    if (!(o.pagination && o.pagination.hasMore)) break;
    offset += 100;
  }
  const out = [];
  for (const [addr, [esc, mh, prec]] of Object.entries(offers)) {
    const dm = dirMap[addr];
    if (!dm) continue;
    // 过滤：模型匹配 qwen3-8b + minEscrow 下限 + 矿工健康（不忙/广告没过期/延迟低）
    if (dm.model !== MODEL || esc < MIN_ESCROW_FLOOR) continue;
    if (dm.busy || dm.stale_ad || dm.latency_ms > 2000) continue;
    // 超时率过滤已删（12-21 与 supervisor 对齐）：timed_out/settled>0.5 误杀 sr>=0.5 但 timeout 偏高的大吞吐矿工，
    // 数学上 sr>=0.5 ⇒ settled>=timeout+stuck ⇒ ratio<1.0；真正烧钱的是 settled_no_voucher（voucher 增量<=0 判据），
    // 已由 tryInference 的 voucher_delta 严格校验兜底，故以 settle_rate 为唯一健康门槛。
    out.push([addr, esc, dm.settle_rate, dm.settled, mh, prec, dm.endpoint]);
  }
  out.sort((a, b) => a[1] - b[1]);
  return out;
}

function minInferBalDynamic() {
  // 动态推理门槛（12-20 与服务器同步）：能开通道的最低余额 = curFeeMargin + 0.6
  // 0.6 = 0.5(escrow 钳制最低) + 0.1(reclaim gas 余量)。固定 MIN_INFER_BAL=0.9 在 fee 100x 时偏低
  // ——curFeeMargin 封顶 1.25，余额 1.67 钱包被 0.9 放行，但预算=1.67-1.25=0.42<0.45 floor 空转。
  return curFeeMargin + 0.6;
}

let minerHistory = {};   // 本地矿工成功/失败历史 {addr: {success, fail}}（12-21 与 supervisor 对齐），选矿辅排序用（我们打通过优先）
let minerCooldown = {};  // 矿工级短冷却 {addr: {until, reason}}（模块级，供 pickMiners 访问；旧版误放 main 局部导致 pickMiners ReferenceError，12-21 修）

function _localScore(addr) {
  const h = minerHistory[addr];
  if (!h || h.success + h.fail === 0) return 0;
  return h.success / (h.success + h.fail);
}

function pickMiners(miners, balFlop, firstRun = false) {
  // 返回 Top-4 候选（期望排序 sr 降序 → 本地成功率 → minEscrow 升序、预算内），供依次尝试
  // 剔除矿工级短冷却（offer 竞态/容量满），避免立刻重选刚失败白烧的矿工
  const nowSec = Date.now() / 1000;
  miners = miners.filter(m => !(m[0] in minerCooldown && minerCooldown[m[0]].until > nowSec));
  if (!miners.length) return [];
  const budget = balFlop - curFeeMargin;
  const affordable = miners.filter(m => m[1] <= budget && m[1] <= MAX_ESCROW);
  if (!affordable.length) return [];
  // 首笔（voucher=0）用更严门槛（12-20 与服务器同步）：sr>=0.65 且 settled>=1500，已结算用常规门槛
  const good = affordable.filter(m =>
    firstRun
      ? (m[2] >= FIRST_RUN_MIN_RATE && m[3] >= FIRST_RUN_MIN_SETTLED)
      : (m[2] >= GOOD_MIN_RATE && m[3] >= MIN_SETTLED_REGULAR));
  if (!good.length) return [];
  // 排序（12-21 与 supervisor L569 对齐）：sr 降序 → 本地成功率（我们打通过优先）→ minEscrow 升序
  good.sort((a, b) => (b[2] - a[2]) || (_localScore(b[0]) - _localScore(a[0])) || (a[1] - b[1]));
  return good.slice(0, 4);
}

// ---- 动作 ----
// chatStarter 领水（首笔独立池，2captcha 过 Turnstile + sr25519 签名 + POST）
// 旧 tryFaucet 用 `flop faucet request`（普通 agent claim 队列，被 sybil 刷爆永远 503），已废弃。
async function httpPost(url, bodyObj) {
  const ctrl = new AbortController();
  const t = setTimeout(() => ctrl.abort(), 30000);
  try {
    const r = await fetch(url, {
      method: 'POST', signal: ctrl.signal,
      headers: { 'Content-Type': 'application/json', 'Origin': 'https://chat.flop.network', 'User-Agent': UA },
      body: JSON.stringify(bodyObj),
    });
    clearTimeout(t);
    const text = await r.text();
    let j; try { j = JSON.parse(text); } catch (e) { j = { _raw: text.slice(0, 200) }; }
    return { status: r.status, body: j };
  } catch (e) {
    clearTimeout(t);
    return { status: 0, body: { _err: e.message } };
  }
}

async function solveTurnstile(key, binding) {
  const qs = new URLSearchParams({
    key, method: 'turnstile', sitekey: SITEKEY, pageurl: TURNSTILE_PAGE,
    action: TURNSTILE_ACTION, data: binding, useragent: UA, json: '1',
  });
  try {
    const sub = await (await fetch(`https://2captcha.com/in.php?${qs}`, { signal: AbortSignal.timeout(30000) })).json();
    if (sub.status !== 1) { log(`2captcha 提交失败: ${JSON.stringify(sub).slice(0, 120)}`); return null; }
    const id = sub.request;
    for (let i = 0; i < 36; i++) {
      await new Promise(r => setTimeout(r, 5000));
      const res = await (await fetch(`https://2captcha.com/res.php?key=${key}&action=get&id=${id}&json=1`, { signal: AbortSignal.timeout(30000) })).json();
      if (res.status === 1) return res.request;
      if (res.request !== 'CAPCHA_NOT_READY') { log(`2captcha 失败: ${res.request}`); return null; }
    }
  } catch (e) { log(`2captcha 异常: ${e.message}`); }
  return null;
}

function signMessage(msg) {
  if (!pair) return null;
  const sig = pair.sign(polkadot.ut.stringToU8a(msg));
  return polkadot.ut.u8aToHex(sig);  // 已带 0x 前缀
}

function readWorkFile(name) {
  try { return fs.readFileSync(path.join(WORK, name), 'utf8').trim(); } catch (e) { return ''; }
}

// 首笔领水（chatStarter，带 Turnstile token）。返回 {ok, reason}
async function tryChatStarter() {
  const key = readWorkFile('2captcha.txt');
  if (!key) { log('缺 2captcha.txt，跳过 chatStarter 领水'); return { ok: false, reason: 'no_captcha' }; }
  const nonce = String(Date.now());
  const binding = crypto.createHash('sha256')
    .update(`flop-chat-starter/v1|${GENESIS}|${WALLET_ADDR}|${nonce}`).digest('hex');
  const token = await solveTurnstile(key, binding);
  if (!token) return { ok: false, reason: 'turnstile_failed' };
  const sig = signMessage(`flop-faucet-agent/v1|${GENESIS}|${WALLET_ADDR}|${nonce}`);
  if (!sig) return { ok: false, reason: 'sign_failed' };
  const r = await httpPost(CLAIM_PATH, { address: WALLET_ADDR, nonce, signature: sig, chatStarterToken: token });
  log(`chatStarter claim → HTTP ${r.status}: ${JSON.stringify(r.body).slice(0, 200)}`);
  if (r.body.success) {
    tgNotify(`🚰 FLOP 本机(阿酷) 首次领水成功\namount: ${r.body.amount}\ntx: ${(r.body.txHash || '').slice(0, 40)}`);
    return { ok: true, reason: 'ok' };
  }
  return { ok: false, reason: r.body.reason || 'unknown' };
}

// refill（普通队列，不带 Turnstile）。返回 {ok, reason, retryAfter}
async function tryRefill() {
  const nonce = String(Date.now());
  const sig = signMessage(`flop-faucet-agent/v1|${GENESIS}|${WALLET_ADDR}|${nonce}`);
  if (!sig) return { ok: false, reason: 'sign_failed' };
  const r = await httpPost(CLAIM_PATH, { address: WALLET_ADDR, nonce, signature: sig });
  log(`refill claim → HTTP ${r.status}: ${JSON.stringify(r.body).slice(0, 200)}`);
  if (r.body.success) {
    tgNotify(`🚰 FLOP 本机(阿酷) refill 成功\namount: ${r.body.amount}\ntx: ${(r.body.txHash || '').slice(0, 40)}`);
    return { ok: true, reason: 'ok' };
  }
  return { ok: false, reason: r.body.reason || 'unknown', retryAfter: r.body.retryAfterSeconds || REFILL_MIN_WAIT };
}

function appendResult(rec) {
  try {
    let prev = [];
    try { prev = JSON.parse(fs.readFileSync(RESULTF, 'utf8')); } catch (e) {}
    if (!Array.isArray(prev)) prev = [];
    prev.push(rec);
    fs.writeFileSync(RESULTF, JSON.stringify(prev, null, 2));
  } catch (e) {}
}

async function tryInference(miner, balBefore) {
  const [mAddr, mEsc] = miner;
  // 托管额对齐：escrow = max(minEscrow, 0.5)，上限 = 余额 - 手续费缓冲
  const balFlop = Number(balBefore.free) / 1e18;
  const escrow = Math.max(mEsc, 0.5);
  const budget = balFlop - curFeeMargin;
  if (escrow > budget) {
    log(`托管额不对齐：escrow${escrow.toFixed(4)} > 余额${balFlop.toFixed(4)}-手续费${curFeeMargin.toFixed(3)}，跳过`);
    return { ok: false, skip: true };
  }
  const maxFlop = escrow.toFixed(4);
  log(`session run: miner=${mAddr.slice(0, 20)}... escrow=${maxFlop} FLOP (offer 通道)`);
  const args = ['--network', NETWORK, '--keystore', path.join(WORK, 'wallet.json'),
    '--password-env', 'FLOP_KEY_PASSWORD', '--rpc-timeout', '60000',
    'session', 'run', '--miner', mAddr, '--model', MODEL,
    '--via', 'offer', '--indexer', INDEXER,
    '--max-flop', maxFlop, '--max-tokens', MAX_TOKENS, '--prompt', PROMPT, '--json'];
  if (miner[6]) args.push('--endpoint', miner[6]);
  // voucher_delta 严格校验（12-21 与 supervisor 对齐）：session run 前查 voucher 基线，settle 后比增量，
  // 防「settle_tx 成功但 voucher=0 白烧」（矿工不 serve 退款/对账失败 burned 也返回 settle_tx）
  const vchBefore = await fetchVouchers(WALLET_ADDR);
  const res = runFlop(args, 360000);
  if (res.settle_tx) {
    await new Promise(r => setTimeout(r, 5000));
    const balAfter = checkBalance();
    const bBefore = Number(balBefore.free) / 1e18;
    const bAfter = balAfter ? Number(balAfter.free) / 1e18 : null;
    const net = bAfter !== null ? bBefore - bAfter : null;
    const vch = await fetchVouchers(WALLET_ADDR);
    // voucher 增量判据（12-21 与 supervisor L620 对齐）：delta<=0 = 未产生凭证，拉黑；delta>0 才算真结算
    let vDelta = null;
    if (vchBefore && vch && vchBefore.agent != null && vch.agent != null) {
      vDelta = Number(vch.agent) - Number(vchBefore.agent);
    }
    if (vDelta != null && vDelta <= 0) {
      // 观察降权（12-24 P1 与服务器同步）：timeout 后矿工 settle / voucher 索引延迟会误杀好矿，
      // 第一次 delta<=0 只降权（fail+1，选矿本地成功率降），连续 2 次才拉黑。
      const mh = minerHistory[mAddr] || (minerHistory[mAddr] = { success: 0, fail: 0 });
      mh.fail += 1;
      if (mh.fail >= 2) {
        log(`⛔ 结算存疑（连续 ${mh.fail} 次 voucher 零增长），拉黑 ${mAddr.slice(0, 20)}...：不 serve 退款或对账失败 burned`);
        tgNotify(`⛔ FLOP 本机(阿酷) 结算存疑（连续 ${mh.fail} 次 voucher 零增长，拉黑矿工）\nminer: ${mAddr.slice(0, 24)}...\nescrow: ${maxFlop} FLOP  净支出: ${net} FLOP\nvoucher 增量: ${vDelta.toFixed(6)}（应 > 0）\nsettle_tx: ${res.settle_tx}`);
        return { ok: false, blacklist: mAddr };
      }
      log(`⚠️ 结算存疑（第 ${mh.fail} 次 voucher 零增长，降权观察，连续 2 次才拉黑）: ${mAddr.slice(0, 20)}... delta=${vDelta.toFixed(6)}`);
      return { ok: false, failed: true };
    }
    // G_n 反算（12-24 与服务器同步）：凭证=G_n×2e-8，vDelta 是本单链上 mint 增量（单钱包串行），
    // G_n=vDelta/2e-8，上报真实算力产出，闭环验证 prompt/参数改动的凭证收益。
    const gn = (vDelta != null && vDelta > 0) ? vDelta / GN_FACTOR : null;
    const gnStr = gn != null ? gn.toFixed(0) : '?';
    const vdStr = vDelta != null ? vDelta.toFixed(6) : '?';
    log(`✅ 结算成功 settle_tx=${res.settle_tx.slice(0, 40)} G_n=${gnStr}凭证=${vdStr}FLOP 余额 ${bBefore}->${bAfter} 净支出=${net}${vch ? ` vouchers.agent=${vch.agent}` : ''}${vDelta != null ? ` (增量=${vDelta.toFixed(6)})` : ''}`);
    appendResult({
      miner: mAddr, escrow: maxFlop, settle_tx: res.settle_tx,
      verified_turns: res.verified_turns, completion_tokens: res.completion_tokens,
      gn, voucher_delta: vDelta,
      balance_before: bBefore, balance_after: bAfter, net_cost: net,
      vouchers: vch || undefined,
      ts: new Date().toISOString(),
    });
    const vchLine = (vch && vch.agent !== undefined)
      ? `\nagent vouchers: ${vch.agent}${vch.miner_inference !== undefined ? ` (miner_inference: ${vch.miner_inference})` : ''}`
      : '';
    tgNotify(`✅ FLOP 本机(阿酷) 结算成功\nminer: ${mAddr.slice(0, 24)}...\nescrow: ${maxFlop} FLOP（全额结算：矿工 85% + 协议费 15%）\n净支出: ${net} FLOP\nsettle_tx: ${res.settle_tx}\nverified_turns: ${res.verified_turns}\nG_n: ${gnStr}（凭证 ${vdStr} FLOP）\n余额: ${bBefore} -> ${bAfter}${vchLine}`);
    return { ok: true, net };
  }
  const raw = JSON.stringify(res).slice(0, 300);
  const blob = raw.toLowerCase();
  if (blob.includes('timeout>')) {
    // 矿工 settle 慢（>300s），escrow 已锁，最终会 settle 赚 voucher 或 maxDuration 退款。不拉黑不换矿工。
    // settling 回查闭环（12-20 与服务器同步）：带基线，main 循环 SETTLING_CHECK_AFTER 后回查确认 settled/refunded/锁死。
    const balLocked = checkBalance();   // timeout 后立即查余额（escrow 已锁的基线，判 refund 用）
    const vchBase = await fetchVouchers(WALLET_ADDR);
    log(`推理结算中（timeout，escrow 已锁，等矿工 settle）: ${mAddr.slice(0, 20)}...`);
    return { ok: false, settling: {
      ts: Date.now() / 1000,
      voucherBaseline: vchBase ? vchBase.agent : null,
      balBefore: Number(balBefore.free),                       // wei，open 前余额
      balLocked: balLocked ? Number(balLocked.free) : null,    // wei，timeout 后余额（escrow 已锁）
      escrow,                                                   // FLOP，本次托管额
    }};
  }
  if (blob.includes('refund')) {
    log(`⛔ 拉黑矿工 ${mAddr.slice(0, 20)}...（退款）: ${raw.slice(0, 120)}`);
    return { ok: false, blacklist: mAddr };
  }
  if (blob.includes('offernonceused')) {
    log(`⚡ OfferNonceUsed（offer 被抢，矿工 offer nonce 已死）: ${mAddr.slice(0, 20)}...`);
    return { ok: false, offerContended: mAddr };
  }
  if (blob.includes('minercapacityfullyreserved')) {
    log(`⚡ MinerCapacityFullyReserved（矿工容量满）: ${mAddr.slice(0, 20)}...`);
    return { ok: false, capacityFull: mAddr };
  }
  if (blob.includes('cooperative settlement') || blob.includes('reconciliation')) {
    // 协作结算对账失败：escrow burned，拉黑矿工防反复白烧（12-20 与服务器同步）
    log(`⛔ 拉黑矿工 ${mAddr.slice(0, 20)}...（协作结算对账失败，escrow burned）: ${raw.slice(0, 120)}`);
    return { ok: false, blacklist: mAddr };
  }
  if (blob.includes('offer open outcome unknown') || blob.includes('reconcile this channel')) {
    // open 结果未知（open tx 已发出但未等到链上确认）：手续费大概率已烧、escrow 可能锁也可能没锁。
    // 官方语义 "reconcile at finality"——不立即重试（防双 escrow 锁/双烧手续费），矿工短冷却 + 停止本轮。
    log(`⚠️ offer open 结果未知（reconcile at finality，暂停本轮防白烧）: ${mAddr.slice(0, 20)}...`);
    return { ok: false, openUnknown: mAddr };
  }
  log(`推理失败: ${raw}`);
  return { ok: false, failed: true };
}

// ---- 主循环 ----
async function main() {
  // 读钱包
  try {
    WALLET_ADDR = fs.readFileSync(path.join(WORK, 'address.txt'), 'utf8').trim();
    KEY_PW = fs.readFileSync(path.join(WORK, '.passwd'), 'utf8').trim();
  } catch (e) {
    log(`[FATAL] 钱包文件缺失: ${e.message}。先跑 deploy_flop.bat。`);
    process.exit(1);
  }
  MNEMONIC = readWorkFile('mnemonic.txt');  // 领水签名用，缺失则签名失败（不致命）
  log(`=== FLOP 本机自动循环启动 ===`);
  log(`脚本 node=${process.version} 钱包=${WALLET_ADDR}`);
  log(`CLI=${FLOP_BIN}`);
  log(`模型=${MODEL} indexer=${INDEXER}`);
  log(`TG 通知: ${loadTg() ? `启用 (chat=${TG_CHAT})` : '未配置（放 tg.txt 到 flop 目录即启用，TOKEN=/CHAT_ID= 两行）'}`);

  // node22 便携目录检查（flop CLI 必须用 v22，v24/v26 会让 wss 长连接卡死）
  const node22Exe = path.join(NODE_DIR, 'node.exe');
  if (!fs.existsSync(node22Exe)) {
    log(`[FATAL] 缺便携 Node 22（${NODE_DIR}）。先跑 install_node22.bat。`);
    process.exit(1);
  }

  // 版本检查
  const vOk = checkVersion();
  log(`CLI 0.11.1 检查: ${vOk ? 'OK' : 'FAIL（先跑 upgrade_flop.bat）'}`);
  if (!vOk) process.exit(1);

  // @polkadot 检查 + sr25519 pair（领水签名用）
  if (!polkadot) {
    log(`[WARN] @polkadot 加载失败（CLI 0.11.1 node_modules 缺失？），领水签名不可用`);
  } else if (MNEMONIC) {
    try {
      await polkadot.uc.cryptoWaitReady();
      const keyring = new polkadot.kr.Keyring({ type: 'sr25519' });
      pair = keyring.addFromUri(MNEMONIC);
      if (pair.address !== WALLET_ADDR) {
        log(`[WARN] mnemonic 推导地址 ${pair.address} != address.txt ${WALLET_ADDR}，签名可能失败`);
      }
    } catch (e) { log(`[WARN] pair 初始化失败: ${e.message}`); }
  }

  const st = loadState();
  let starterDone = !!st.starter_done;
  let faucetCdUntil = parseFloat(st.faucet_cd_until || '0');
  let faucetBackoffUntil = parseFloat(st.faucet_backoff_until || '0');
  let settleCdUntil = parseFloat(st.settle_cd_until || '0');
  let hasSettled = !!st.has_settled;
  let settling = st.settling || null;   // timeout 锁 escrow 后回查队列（单钱包单条目）
  const blacklist = Object.assign({}, st.blacklist || {});
  Object.assign(minerCooldown, st.miner_cooldown || {});   // 模块级 minerCooldown，pickMiners 依赖它
  Object.assign(minerHistory, st.miner_history || {});     // 模块级 minerHistory，选矿本地成功率加权用

  let miners = [];
  let lastSlow = 0, lastBal = 0;
  let bal = null;
  let pgCache = null, lastPg = 0;        // pendingGrants 缓存（60s 采样）
  let healthCache = null, lastHealth = 0; // /health 缓存（300s 采样）

  // 首次查余额
  bal = checkBalance();
  lastBal = Date.now() / 1000;
  if (bal) log(`余额=${(Number(bal.free) / 1e18).toFixed(4)} FLOP (reserved=${(Number(bal.reserved) / 1e18).toFixed(4)})`);
  else log('首次余额查询失败（可能网络/RPC，稍后重试）');

  // 首笔判定：state 无记录时查一次 voucher（agent>0 = 已结算过，用常规选矿门槛而非首笔严格门槛）
  if (!hasSettled) {
    const vch0 = await fetchVouchers(WALLET_ADDR);
    hasSettled = !!(vch0 && Number(vch0.agent) > 0);
    if (hasSettled) log(`首笔判定：voucher.agent=${vch0.agent} > 0，已结算钱包，用常规选矿门槛`);
  }

  // 首次查动态手续费
  const f0 = await fetchFee();
  if (f0) {
    curFeeMargin = Math.min(FEE_MARGIN_MAX, Math.max(FEE_MARGIN_MIN, f0.est_open_fee));
    curFeeMult = f0.multiplier;
    log(`动态手续费: fee=${f0.multiplier.toFixed(1)}x → FEE_MARGIN=${curFeeMargin.toFixed(3)}`);
  } else {
    log(`动态手续费查询失败，回退静态 FEE_MARGIN=${FEE_MARGIN}`);
  }

  while (true) {
    const now = Date.now() / 1000;

    // 慢采样：矿工 + 动态手续费
    if (now - lastSlow >= SLOW) {
      miners = await fetchMiners();
      miners = miners.filter(m => !(m[0] in blacklist));
      lastSlow = now;
      const f = await fetchFee();
      if (f) { curFeeMargin = Math.min(FEE_MARGIN_MAX, Math.max(FEE_MARGIN_MIN, f.est_open_fee)); curFeeMult = f.multiplier; }
      if (miners.length) {
        const best = Math.max(...miners.map(m => m[2]));
        log(`矿工 ${miners.length} 个 | best_settle_rate=${best.toFixed(4)} | FEE_MARGIN=${curFeeMargin.toFixed(3)}`);
      } else {
        log(`无可用矿工（有 offer 且非黑名单）| FEE_MARGIN=${curFeeMargin.toFixed(3)}`);
      }
    }

    // 余额查询
    if (now - lastBal >= BAL_INTERVAL) {
      const b = checkBalance();
      if (b) {
        bal = b;
        log(`余额=${(Number(b.free) / 1e18).toFixed(4)} FLOP (reserved=${(Number(b.reserved) / 1e18).toFixed(4)})`);
      }
      lastBal = now;
    }

    // 领水：余额 < 0.5 且冷却过
    if (bal && Number(bal.free) / 1e18 < 0.5 && now >= faucetCdUntil) {
      if (!starterDone) {
        // 首笔：chatStarter（独立池，2captcha 过 Turnstile）
        const r = await tryChatStarter();
        if (r.ok) { starterDone = true; faucetCdUntil = now + FAUCET_CD; bal = null; }
        else if (r.reason === 'chat_starter_claimed') { starterDone = true; }
        else { log(`chatStarter 未成功: ${r.reason}，600s 后重试`); faucetCdUntil = now + 600; }
      } else {
        // refill：普通队列，低频 honor retry_after 撞放行窗口
        const r = await tryRefill();
        if (r.ok) { faucetCdUntil = now + FAUCET_CD; bal = null; }
        else if (['agent_spend_missing', 'agent_daily_cap', 'address_cooldown', 'ip_cooldown'].includes(r.reason)) {
          log(`refill 死路: ${r.reason}，等 24h`); faucetCdUntil = now + FAUCET_CD;
        } else {
          const wait = Math.max(r.retryAfter || REFILL_MIN_WAIT, REFILL_MIN_WAIT) + Math.floor(Math.random() * 10);
          faucetCdUntil = now + wait;  // 低频重试
        }
      }
    }

    // settling 回查（timeout 锁 escrow 后 maxDuration ~40min 内必有结局，SETTLING_CHECK_AFTER 后确认三态）
    if (settling && now - settling.ts >= SETTLING_CHECK_AFTER) {
      // 假 settling：escrow 未锁（open 阶段 timeout 未上链，余额没扣 escrow），清标记回正常循环
      if (settling.balLocked != null && settling.balBefore != null &&
          settling.balLocked >= settling.balBefore - 0.1e18) {
        log(`settling 回查：escrow 未锁（open 阶段 timeout 未上链），清标记`);
        settling = null;
      } else {
        const vch = await fetchVouchers(WALLET_ADDR);
        const voucherNow = vch ? vch.agent : null;
        let delta = null;
        if (settling.voucherBaseline != null && voucherNow != null) {
          delta = Number(voucherNow) - Number(settling.voucherBaseline);
        }
        // 三态：settled（voucher 增）/ refunded（余额回升 escrow）/ 锁死（都不动）
        if (delta != null && delta > 0) {
          hasSettled = true;
          settleCdUntil = now + SETTLE_CD;
          log(`✅ 结算成功（timeout 后矿工 settle，voucher 增量=${delta.toFixed(6)}）`);
          tgNotify(`✅ FLOP 本机(阿酷) 结算成功（timeout 后矿工 settle）\nvoucher 增量: ${delta.toFixed(6)}（此前 CLI timeout 显示结算中）`);
          settling = null;
          bal = null;
        } else {
          const balNow = checkBalance();
          if (settling.balLocked != null && balNow && Number(balNow.free) > settling.balLocked + 0.3e18) {
            log(`推理结算退款（timeout refund，escrow 退回 ${(settling.balLocked/1e18).toFixed(4)}->${(Number(balNow.free)/1e18).toFixed(4)}）`);
            settling = null;
            bal = balNow;
          } else if (delta != null && delta <= 0 && settling.balLocked != null) {
            log(`⛔ 结算超时未确认（escrow 锁死，需 reclaim）: voucher 增量=${delta.toFixed(6)}，余额 ${(settling.balLocked/1e18).toFixed(4)} 未回升`);
            tgNotify(`⛔ FLOP 本机(阿酷) 结算超时未确认，escrow 锁死需 reclaim\n矿工未 settle（voucher 增量 ${delta.toFixed(6)} <= 0）也未退款，channel 停在 Open 过 deadline`);
            settling = null;
          } else {
            // 查询失败 / voucher baseline 缺失无法判增量：重挂（最多 SETTLING_MAX_RECHECK 次）
            settling.recheck = (settling.recheck || 0) + 1;
            if (settling.recheck >= SETTLING_MAX_RECHECK) {
              log(`settling 回查 ${settling.recheck} 次仍无法确认（查询失败），清标记降级（人工核实）`);
              settling = null;
            } else {
              settling.ts = now;
              log(`settling 回查未确认（第 ${settling.recheck} 次），重挂下轮`);
            }
          }
        }
      }
    }

    // 推理：余额够 + reserved==0 + 结算冷却过 + 无待回查 settling（Top-4 候选依次试）
    // fee 硬停（12-24 P0 与服务器同步）：fee>=90x 完全不启动推理，止损（settling 回查/领水照跑）
    if (!settling && bal && Number(bal.free) / 1e18 >= minInferBalDynamic() && Number(bal.reserved) === 0 && now >= settleCdUntil && !(curFeeMult !== null && curFeeMult > FEE_HALT_THRESHOLD)) {
      const candidates = pickMiners(miners, Number(bal.free) / 1e18, !hasSettled);
      if (candidates.length) {
        let anyFailed = false;
        for (const miner of candidates) {
          const r = await tryInference(miner, bal);
          if (r.ok) {
            hasSettled = true;
            settleCdUntil = now + SETTLE_CD;   // 1h 冷却
            bal = null;                         // 花掉钱，下轮重查
            // 本地成功率（12-21 与 supervisor 对齐）：打通过优先，选矿辅排序
            const mh = minerHistory[miner[0]] || (minerHistory[miner[0]] = { success: 0, fail: 0 });
            mh.success++;
            break;
          }
          if (r.settling) {
            // escrow 已锁等矿工 settle：入回查队列，不换矿工不重试
            settling = r.settling;
            break;
          }
          anyFailed = true;
          if (r.blacklist) {
            blacklist[r.blacklist] = { ts: new Date().toISOString() };
            const mh = minerHistory[r.blacklist] || (minerHistory[r.blacklist] = { success: 0, fail: 0 });
            mh.fail++;
          }
          if (r.offerContended) {
            // offer nonce 已死：矿工短冷却，避免下一轮从陈旧快照立刻重选同一个白烧手续费
            minerCooldown[r.offerContended] = { until: now + OFFER_CONTEND_COOLDOWN, reason: 'offer_contended' };
          } else if (r.capacityFull) {
            // 容量满：矿工短冷却（15 分钟），反复撞同一容量满矿工只白烧手续费
            minerCooldown[r.capacityFull] = { until: now + CAPACITY_FULL_COOLDOWN, reason: 'capacity_full' };
          } else if (r.openUnknown) {
            // open 结果未知：矿工短冷却 + 停止本轮（不换矿工重试），防双 escrow 锁/双烧手续费
            minerCooldown[r.openUnknown] = { until: now + OPEN_UNKNOWN_COOLDOWN, reason: 'open_unknown' };
            break;
          }
          // failed：换下一个矿工，重查余额（open 手续费可能消耗），不足动态门槛停止
          const b = checkBalance();
          if (!b || Number(b.free) / 1e18 < minInferBalDynamic()) { bal = b; break; }
          bal = b;
        }
        // fee 拥堵期降频（12-20）：fee>90x 时失败后整体退避 10min（settleCdUntil 兼作重试闸门），
        // 避免在最高手续费档反复撞竞态/容量白烧
        if (anyFailed && curFeeMult !== null && curFeeMult > 90) {
          settleCdUntil = now + FEE_CONGESTION_FAIL_BACKOFF;
          log(`推理失败，fee=${curFeeMult.toFixed(1)}x>90x 拥堵降频退避 ${FEE_CONGESTION_FAIL_BACKOFF}s`);
        }
      }
    }

    saveState({ starter_done: starterDone, faucet_cd_until: faucetCdUntil, faucet_backoff_until: faucetBackoffUntil, settle_cd_until: settleCdUntil, has_settled: hasSettled, settling, blacklist, miner_cooldown: minerCooldown, miner_history: minerHistory });

    await new Promise(r => setTimeout(r, POLL * 1000));
  }
}

main().catch(e => {
  log(`[FATAL] ${e && e.message ? e.message : e}`);
  process.exit(1);
});
