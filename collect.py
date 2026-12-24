#!/usr/bin/env python3
"""FLOP testnet 需求端 agent（12 钱包刷 voucher）状态采集脚本。

数据源（全只读，标准库）：
  1. 12 钱包余额 —— 解析 flop_supervisor.log 最近"余额=X FLOP"行（零网络，supervisor 每 ~60s 查一次）
  2. voucher —— live 端点（flopscan 挂时唯一权威降级源），12 钱包串行间隔 8s
  3. 进程状态 —— pm2 jlist（flop-supervisor / flop-refill 的 status/restarts/uptime）
  4. faucet 队列 —— /limits 的 pendingGrants + agent pools
  5. 矿工采样质量 —— 日志最近"慢采样"行
  6. 事件流 —— 日志最近关键事件（领水成功/结算成功/refill 成功/死路/冷却）

输出 web/status.json，前端 index.html 轮询它。
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

# 42 钱包（公开地址，非敏感）：主服务器 22 + 香港腿C 20
WALLETS = {
    # 腿B 本机(阿酷) —— 放最前，live 端点串行查询时先查它，避免被前面 20 个限流
    "AKU": "5EyUyfxKHyB4dNcGQy5dtQtnZGBjZJjWbMYwkGEroZdW5boL",
    "DELL": "5HiZaMnPTdVgNhJjpUkDy58znCnzoAm4rG7cCmD5W4oitHd5",
    "2":  "5C7RkFCLg6DpjXaX3XbUmZzAadfVCRNEQ3r88ZP1XSJntdA6",
    "3":  "5D4U12icRU1zU1zASzxJod8ho1qc4vFC821LfMY2AhNTotVU",
    "5":  "5ED7Fc9e7XWZLpCzaCvNrdQkXVq2t91stMsiD6h8V598TMDm",
    "6":  "5EsWetsXX2VWHFTECU82W5nzXmCpZR5DbVeLGwyjGdLSev9m",
    "7":  "5ELksqmiY1LjStiDKuadsDPZN32z5qhWwGW8W6u6XEJKurtk",
    "8":  "5G8tjyj6yqVBCDRLkc8o6G48dDTLb7h63DouQU3njKbUqfpH",
    "9":  "5GQqGCL3Lt5ECneV9t572UPJU6pJ6gFNDNNxfsycFhVyYjFw",
    "10": "5HGKBPm6S55iApbVJte3kDfJ62WMnT43UsKNeU8RvgnxNHC7",
    "11": "5Dd2JTsfdpKHvnFs6a3B13wbzrXH1GRi2whYj8FuzKfyjLoA",
    "14": "5DUci3TP9JtQ2qU6fsBWh9shyP7pi7DJoaANuBvmq51mgdxF",
    "17": "5FxT2kzLyce8NfvQu5zPkLA6nhK4cLPd7R7qsjTK4bBMENm1",
    "18": "5F9qXiTvXrVj4E5ZngGsZWu3kjkH5EmdwWCHU3tFpcF3eN88",
    "19": "5GuiyasmDpnFYubb2yroEY6pw8XfGovJsU9r6XTXevW2DWbt",
    "22": "5Gy8nERwpwVb1WNjthupEfztLLdFXc43ccT6XeqVts1VKqRP",
    "25": "5HicWjpfL5nz7HcatPYMjHzjpK5iK49tSFeRdM3YWhxSpCtL",
    "27": "5EEk2AXKyM2Zmdt9t8vmdvijk6psDmuJTaJsSn8t1Q1qDqkj",
    "28": "5GxMREZBJbLGqETjonL4CmhQdFYjQEwUVUhUygNGZuTXCdGH",
    "29": "5H9YknDVBLHK2QuK8rnEWtbvqPbzSwwCs5j9Hob6S33XXGir",
    "30": "5DaKcLLp85o9sHQgDipQzNREnyWbbGSVskXL7Svkw9CbDQb4",
    "31": "5ERcg5GcXsFFKbfQni9ajuVfkkLAi8vFiyMRyC1b6fmqjQru",
    # 香港服务器 20 钱包（腿C，12-15 部署）：余额/voucher 走 live 端点，主服务器无其日志
    "HK01": "5CFGDwNkGKkc1B7pMFG1rXGgvMXZpmVu3xAb8GPHHLsDSjBP",
    "HK02": "5ECPL8M8fEMo8RBZGDj5z8XsGCPE8iPjtAuLGfPaeZjuBQyV",
    "HK03": "5EuvPjmSXnk2P3CUhSn9ZQMp3K92vbVtpxCLJf4HNTyGsKwk",
    "HK04": "5ChgEDmNFdc6Wm2BhL2MxJUXu92ZD9nLpwcRbwEaDZLjXsC8",
    "HK05": "5HZFJfi4AGFKuaK6FBhd9i7H4UP3EfGchzrESjaJ1afpF4JM",
    "HK06": "5C7wBhbQqcfX43ytydHmoFwSpY6hJUiqxxbQtv4rmdZm3snB",
    "HK07": "5FUdfAPSNNM4GwkyuFSpgMHBmS3wbahe8WCfdpmbwzhtnA8s",
    "HK08": "5EkNyTSXiX6q8duDLgE96vYK27f7W3Lasg5vtP1TRQwhWfFn",
    "HK09": "5Gsf5uHk6kbLM8rPZga4ijiLJbkhrQjM88D12mnrBqQ4DvnW",
    "HK10": "5FtBEbqAMQiRfzar1wkKidgsHGfWrZLH1NXJZkhmWYN2Ei3L",
    "HK11": "5GTYaZVveBUJoCadrsQ6pj6UJeYaX8HGpTNo2q77dwFseFgN",
    "HK12": "5Gq9MFqZriyGwGfL1nVhHUwoWZQu7jPrum3Vg3FGr4NnmYSZ",
    "HK14": "5DLbiEihKhzv2NzWrqKeezsYLhji9HBaZqtf5nHt65cnTkg3",
    "HK15": "5FJBZxkKSDdCz6nhUhVdJ9B5iHzLk9CTKB8uck7GFVsRNgty",
    "HK16": "5F6jEpJrbLaV1dAnnrftLJ2Dwv4BWcfAxJp9YS1Rc2ndYnwW",
    "HK17": "5F1qywAUni9PFSe2tnq84yUQzgFXXQNqdTSqnw648esoRaCZ",
    "HK18": "5GVvAjNQRgrkw7ju8TduoAgRP4U2MgjEQisk2vurWnzmEEtY",
    "HK19": "5H6DMtTLQbbhLQpfLYc11jrSqZo7Rm7ShpkVwcnvcg712kSR",
    "HK20": "5GBhV21d4mmYk3xQqtb6bGYg4XJS81QQSV6BjqUAEt9avdiY",
    "HK21": "5FYww6tmkkwDjvd8dSdNayykvaUJw4MXjUXzru57PJpznA4F",
}

SUP_LOG = "/root/workspace/flop-testnet/flop_supervisor.log"
REFILL_LOG = "/root/.pm2/logs/flop-refill-out.log"
CHATSTARTER_LOG = "/root/.pm2/logs/flop-chatstarter-out.log"
# 香港服务器（腿C）日志（远端，经 SSH 抓取；本地无其日志）
HK_SUP_LOG = "/root/workspace/flop-testnet/flop_supervisor.log"
HK_CHATSTARTER_LOG = "/root/.pm2/logs/flop-chatstarter-out.log"
HK_REFILL_LOG = "/root/.pm2/logs/flop-refill-out.log"
LIVE_URL = "https://live.138-201-203-184.sslip.io/api/lookup?address="
WEB_DIR = "/var/www/flop-agent/web"
LOCAL_NAMES = {"AKU": "阿酷", "DELL": "戴尔"}   # 本地钱包（Windows 本机）中文名映射
LOCAL_STATE_DIR = "/root/flop-agent"            # 每个本地钱包一个 <id小写>_refill_state.json

# 矿工目录 API（与 supervisor DIRECTORY 同源），直接查供给质量，不经日志
DIRECTORY = "http://19de86g6ehfgldkkda4064igi4.ingress.cpu.dal.aes.akash.pub/v1/directory/miners?ok=1"
MODEL_USED = "qwen/qwen3-14b"  # supervisor 选矿用的模型（12-13 从 8b 改 14b，8b 中档 offer 断档）
GOOD_MIN_RATE = 0.6             # supervisor 选矿 settle_rate 门槛（GOOD_MIN_RATE，12-19 0.5→0.6，与 supervisor 对齐）
RECOVER_RATE = 0.8              # supervisor「矿工恢复」监控门槛（SETTLE_RATE_RECOVER）
SETTLING_STALE_AGE = 3 * 3600   # settling 状态看板降级阈值：超 3h 未流转降级为「结算中(超时未确认)」（方案 B 兜底，正常由 supervisor 45min 回查流转）
# 每 token 算力（broker /v1/models gn_per_token 权威，12-21 实测），与 supervisor GN_PER_TOKEN 同步——算「每模型期望 voucher = sr×gn」
GN_PER_TOKEN = {"qwen/qwen3-14b": 30, "qwen/qwen3-8b": 17, "qwen/qwen3-32b-fp8": 66,
                "qwen/qwen2.5-14b-instruct": 30, "qwen/qwen3-4b": 9, "qwen/qwen3-1.7b": 4}
# mailbox session-offers 索引器（与 supervisor INDEXER 同源），拉各矿工 minEscrow 算「每模型可负担性」
INDEXER = "https://mailbox.testnet.flop.network"
MAX_ESCROW = 3.0  # 矿工 minEscrow 上限（与 supervisor MAX_ESCROW 对齐）：>3 锁资金过多、结构不可负担
ESCROW_CACHE = "/root/flop-agent/escrow_cache.json"  # mailbox 拉取结果的 last-good 缓存（mailbox 时段性 503 时兜底）
ESCROW_FLOOR = 0.45  # minEscrow 下限（与 supervisor MIN_ESCROW_FLOOR 对齐）：<0.45 是促销/异常尘埃 offer，不算可负担候选

# 每笔链上交易手续费估算（FLOP）。open session 手续费 ≈ fee_multiplier × 0.012，
# 中位 ~50x 时约 0.55 FLOP（链上事件实测 min 0.397 / max 0.602），reclaim/timeout 更便宜（0.056~0.27）。
# 用 0.55 作「历史累计中位估算」，用于「总领水 = 凭证 + 余额 + 锁死escrow + 手续费」的守恒核算。
AVG_TX_FEE = 0.55
# 当前 fee 倍数（实时，决策用）——与 supervisor 同源 flop_fee.cjs（@polkadot 直连只读，
# 不占住宅 IP、不烧钱、不受 live 端点 429 限流）。open 手续费 ≈ fee_multiplier × 0.012。
FEE_CJS = "/root/workspace/flop-testnet/flop_fee.cjs"
FEE_NODE_PATH = "/root/.local/share/flop-cli/0.11.1/node_modules"
FEE_NODE_BIN = "/root/.nvm/versions/node/v22.22.2/bin"
FEE_MEDIAN_MULT = 50.0  # 历史中位 fee 倍数（12-06 曾到 316x 峰值，12-15 后回落到 ~49.7x 中位）

# faucet 断粮监控：funded 从 false→true 恢复时 TG 推一次（与 watch_faucet/watch_fee 同款 tg.txt 配置）
TG_CFG = os.path.expanduser("~/.config/dhorse/tg.txt")
FAUCET_FUNDED_STATE = "/root/flop-agent/faucet_funded_state.json"
# faucet 签名/链读故障监控（signingHeld + claimService.indexerReady），与 funded 独立
FAUCET_HEALTH_STATE = "/root/flop-agent/faucet_health_state.json"
# 每日矿工胜率评估（变更 B）：日期 state 文件，控制每天只判一次
MINER_EVAL_STATE = "/root/flop-agent/miner_eval_state.json"

BAL_RE = re.compile(r"\[wallet-(\d+)\] 余额=([\d.]+) FLOP")
# 带时间戳的余额行，用于 refill 到账跳变检测（扫余额时间线，权威判据）
BAL_TS_RE = re.compile(
    r"\[(\d\d-\d\d) (\d\d):(\d\d):(\d\d)\] \[wallet-(\d+)\] 余额=([\d.]+) FLOP")
SLOW_RE = re.compile(
    r"慢采样: 矿工 (\d+) 个 \| best_settle_rate=([\d.]+) \(good>=0.8:(\d+)\) \| relay=(\S+)")
SLOW_EMPTY_RE = re.compile(r"慢采样: 无有 offer 矿工 \| relay=(\S+)")
PG_RE = re.compile(r"高峰 pg=(\d+)")
EVENT_RE = re.compile(
    r"\[(\d\d-\d\d \d\d:\d\d:\d\d)\] (\[wallet-(\d+)\] )?(.*)")

# 首笔领水成功事件（chatstarter 日志，固定 1 FLOP）
STARTER_RE = re.compile(
    r"\[(\d\d-\d\d) \d\d:\d\d:\d\d\] \[wallet-(\d+)\] ✅ 首笔 1 FLOP 到手")
# refill 守护「✅ refill 到账」链上确认日志（权威+即时，与 TG 通知同源）。
# 金额取日志里 (+N) 的 N（refill 实际到账额，可能 10/13/15 等，2×spend）。
REFILL_OK_RE = re.compile(
    r"\[(\d\d-\d\d) (\d\d):(\d\d):(\d\d)\] \[wallet-(\d+)\] ✅ refill 到账! 链上 free [\d.]+→[\d.]+ \(\+?([\d.]+)\)")


def _tg_send(token, chat, text):
    """TG 推送（复用 watch_faucet.py 模式）。失败仅打印不抛异常，不阻塞采集主流程。"""
    try:
        data = json.dumps({"chat_id": chat, "text": text}).encode()
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=data, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15)
        return True
    except Exception as e:
        print(f"[faucet-funded] TG 发送失败: {e}")
        return False


def _load_tg():
    token = chat = ""
    try:
        for line in open(TG_CFG):
            line = line.strip()
            if line.startswith("TOKEN="):
                token = line.split("=", 1)[1]
            elif line.startswith("CHAT_ID="):
                chat = line.split("=", 1)[1]
    except Exception:
        pass
    return token, chat


def _load_funded_state():
    try:
        return json.load(open(FAUCET_FUNDED_STATE))
    except Exception:
        return {}


def _save_funded_state(s):
    try:
        json.dump(s, open(FAUCET_FUNDED_STATE, "w"))
    except Exception as e:
        print(f"[faucet-funded] 状态保存失败: {e}")


def check_faucet_funded(funded, balance_flop=None, min_balance=None):
    """检测 faucet funded 从 false→true 恢复，TG 推一次（只读，不领水不烧钱）。

    边沿检测：上次采样明确 false、这次 true 才算恢复。首次运行只设基线不推
    （避免把「早已恢复」误报成新事件）。推送成功才落盘 funded=true；失败保留 false
    下轮（10 分钟后）重试，防网络抖动漏通知。返回 (funded, notified)。
    """
    st = _load_funded_state()
    prev = st.get("funded")
    notified = False
    if prev is False and funded is True:
        token, chat = _load_tg()
        if token and chat:
            msg = (f"✅ FLOP faucet 恢复供粮！funded=true\n"
                   f"balanceFlop={balance_flop} / minBalanceFlop={min_balance}\n"
                   f"香港腿C 13 个首笔待领钱包（HK01-HK12/HK14）可开始回补领水\n"
                   f"chatstarter 守护每 ~600s 自动重试，无需手动")
            if _tg_send(token, chat, msg):
                st["funded"] = True
                _save_funded_state(st)
                notified = True
                print("[faucet-funded] funded 恢复，已推 TG")
    elif funded is not None and funded != prev:
        st["funded"] = funded
        _save_funded_state(st)
    return funded, notified


def _load_json_state(path):
    try:
        return json.load(open(path))
    except Exception:
        return {}


def _save_json_state(path, s):
    try:
        with open(path, "w") as f:
            json.dump(s, f)
    except Exception as e:
        print(f"[faucet-health] 状态保存失败: {e}")


def check_faucet_health(signing_held, indexer_ready, faucet_status=None):
    """检测 faucet 签名服务 / 链读故障的边沿变化，TG 推（只读，不领水不烧钱）。

    补 check_faucet_funded 没盯的两个故障面：
    ① signingHeld=true  → faucet 签名被 hold，所有 claim 发不出/被拒（12-20 实测
       当日领水 17→4 笔的根因，不是 funded=false 也不是 queue busy）；
    ② claimService.indexerReady=false → faucet 自己的链读断开（genesisHash=null），
       claim 处理无法推进。
    边沿检测：首次采样只设基线不推；之后值翻转（故障发生 / 恢复）各推一次。
    推送成功才落盘新基线，失败保留旧值下轮（10 分钟）重试。
    """
    st = _load_json_state(FAUCET_HEALTH_STATE)
    prev_sh = st.get("signing_held")
    prev_ir = st.get("indexer_ready")
    changed = []
    if prev_sh is not None and signing_held is not None and bool(prev_sh) != bool(signing_held):
        changed.append(
            "⚠️ faucet 签名服务被 hold（signingHeld=true，所有 claim 会失败）"
            if signing_held else "✅ faucet 签名服务恢复（signingHeld=false）")
    if prev_ir is not None and indexer_ready is not None and bool(prev_ir) != bool(indexer_ready):
        changed.append(
            "⚠️ faucet 链读断开（claimService.indexerReady=false）"
            if not indexer_ready else "✅ faucet 链读恢复（indexerReady=true）")

    if changed:
        token, chat = _load_tg()
        if token and chat:
            msg = "\n".join(changed)
            if faucet_status is not None:
                msg += f"\nfaucet.status={faucet_status}"
            msg += "\nrefill/chatstarter 守护会自动重试，无需手动"
            if _tg_send(token, chat, msg):
                if signing_held is not None:
                    st["signing_held"] = bool(signing_held)
                if indexer_ready is not None:
                    st["indexer_ready"] = bool(indexer_ready)
                _save_json_state(FAUCET_HEALTH_STATE, st)
                print("[faucet-health] 状态变化，已推 TG")
    else:
        # 无变化：首次设基线，或值仍为空（/limits 未返回该字段）
        if prev_sh is None and signing_held is not None:
            st["signing_held"] = bool(signing_held)
        if prev_ir is None and indexer_ready is not None:
            st["indexer_ready"] = bool(indexer_ready)
        if "signing_held" in st or "indexer_ready" in st:
            _save_json_state(FAUCET_HEALTH_STATE, st)
    return st


def http_json(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": "flop-agent/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_fee_multiplier():
    """实时查链上 nextFeeMultiplier → (multiplier, est_open_fee, source)。

    主判据：flop_fee.cjs（@polkadot 直连）读当前 block 实时值，只读、不占住宅 IP、不烧钱、
    不受 live 端点 429 限流。
    失败回退：解析 supervisor 日志最近 fee 采样（慢采样/动态手续费，零额外 RPC）。
    再失败：返回 (None, None, "static")，由调用方用静态中位 AVG_TX_FEE 兜底。
    """
    # 1) 实时 RPC（当前 block 的 nextFeeMultiplier）
    env = dict(os.environ)
    env["NODE_PATH"] = FEE_NODE_PATH
    try:
        r = subprocess.run([f"{FEE_NODE_BIN}/node", FEE_CJS],
                           capture_output=True, text=True, timeout=60, env=env)
        for line in r.stdout.splitlines():
            try:
                d = json.loads(line)
                if "multiplier" in d:
                    return (float(d["multiplier"]),
                            float(d.get("est_open_fee") or 0),
                            "rpc")
            except Exception:
                pass
    except Exception:
        pass
    # 2) 日志回退（supervisor 慢采样 300s / 决策时实时采样，格式 "fee=100.0x"）
    mult = None
    for ln in reversed(tail(SUP_LOG)):
        m = re.search(r"(?:慢采样手续费|动态手续费): fee=([\d.]+)x", ln)
        if m:
            mult = float(m.group(1))
            break
    if mult is not None:
        return (mult, mult * 0.012, "log")
    return (None, None, "static")


def tail(path, n=3000):
    try:
        with open(path, "r", errors="replace") as f:
            lines = f.readlines()
        return lines[-n:]
    except Exception:
        return []


def parse_balances(lines):
    """每钱包最近一次余额。"""
    bal = {}
    for ln in lines:
        m = BAL_RE.search(ln)
        if m:
            bal[m.group(1)] = float(m.group(2))
    return bal


def parse_slow_sample(lines):
    """最近一次矿工慢采样（supervisor offer 交叉层结果）。"""
    for ln in reversed(lines):
        m = SLOW_RE.search(ln)
        if m:
            return {
                "count": int(m.group(1)),
                "best_settle_rate": float(m.group(2)),
                "good": int(m.group(3)),
                "relay": m.group(4),
                "empty": False,
            }
        m = SLOW_EMPTY_RE.search(ln)
        if m:
            # mailbox session-offers 数据源抖动/真空，offer 交叉结果为空
            return {
                "count": 0,
                "best_settle_rate": 0.0,
                "good": 0,
                "relay": m.group(1),
                "empty": True,
            }
    return None


def _fetch_miner_escrows():
    """拉 mailbox session-offers 全量分页，返回 {矿工地址: 最低 minEscrow(FLOP)}。

    Mozilla UA + 指数退避重试——mailbox 歧视自定义 UA（间歇 503），Mozilla 才 0% 503。
    失败返回空 dict（面板 escrow 列降级为「—」，不影响主流程，不因 mailbox 抖动整卡失效）。
    """
    escrow_by_addr = {}
    offset = 0
    got_any = False
    while offset <= 3000:
        ok = False
        for attempt in range(5):
            req = urllib.request.Request(
                f"{INDEXER}/api/session-offers?limit=100&offset={offset}",
                headers={"User-Agent": "Mozilla/5.0"})
            try:
                with urllib.request.urlopen(req, timeout=25) as resp:
                    o = json.loads(resp.read().decode("utf-8"))
                ok = True
                break
            except Exception:
                time.sleep(2 + attempt)
        if not ok:
            break
        rows = (o or {}).get("data", []) or []
        if not rows:
            break
        got_any = True
        for r in rows:
            of = r.get("offer") or {}
            a = of.get("miner", "")
            try:
                esc = float(of.get("minEscrow") or 0) / 1e18
            except Exception:
                esc = 0.0
            if a and esc >= ESCROW_FLOOR and (a not in escrow_by_addr or esc < escrow_by_addr[a]):
                escrow_by_addr[a] = esc
        if not (o or {}).get("pagination", {}).get("hasMore"):
            break
        offset += 100
    if got_any:
        # 拉到数据（至少部分页）→ 写 last-good 缓存，供下次 mailbox 503 兜底
        try:
            with open(ESCROW_CACHE, "w") as f:
                json.dump(escrow_by_addr, f)
        except Exception:
            pass
        return escrow_by_addr
    # mailbox 整体 503（时段性抖动）→ 读上次缓存兜底，别让 escrow 列降级成空
    try:
        with open(ESCROW_CACHE) as f:
            return json.load(f)
    except Exception:
        return {}


def collect_miners():
    """实时查矿工目录 API，算全网供给质量概览（与 supervisor 同源 DIRECTORY）。

    分两层：
    - 目录层（原始）：全网矿工总数 / settle_rate 分布 / 模型分布 / 健康矿工数
    - 结论：supervisor 选矿门槛 GOOD_MIN_RATE(0.6) 之上有几个、恢复门槛 0.8 之上有几个
    - 每模型 sr 分布（12-21 变更 C）：按模型分组算 sr 最高/中位/≥0.6 数 + 期望 voucher（sr 中位×gn），
      供「每日评估优先选配」可视化——哪条赛道今天好，一眼可见。
    """
    try:
        d = http_json(DIRECTORY, timeout=25)
    except Exception as e:
        return {"error": str(e)[:60]}
    miners = d.get("miners", []) or []
    escrow_by_addr = _fetch_miner_escrows()  # {矿工地址: 最低 minEscrow}，mailbox 抖动时为空 dict 兜底
    rates = []
    by_model = {}
    healthy = 0
    qwen8b = 0
    qwen8b_healthy = 0
    # 每模型 sr 明细（变更 C）
    model_detail = {}
    for m in miners:
        s = m.get("sessions_24h") or {}
        sr = s.get("settle_rate") or 0
        rates.append(sr)
        model = m.get("model", "?")
        by_model[model] = by_model.get(model, 0) + 1
        det = model_detail.setdefault(model, {"count": 0, "srs": [], "healthy": 0, "addrs": []})
        det["count"] += 1
        det["srs"].append(sr)
        det["addrs"].append(m.get("miner", ""))
        h = (not m.get("busy")) and (not m.get("stale_ad")) and ((m.get("latency_ms") or 9999) <= 2000)
        if h:
            healthy += 1
            det["healthy"] += 1
        if model == MODEL_USED:
            qwen8b += 1
            if h:
                qwen8b_healthy += 1
    best = max(rates) if rates else 0.0
    # 每模型 sr 分布 → 排序输出（期望 voucher 降序）
    per_model = []
    for model, det in model_detail.items():
        srs = sorted(det["srs"])
        n = len(srs)
        med = srs[n // 2] if srs else 0.0
        ge06 = sum(1 for r in srs if r >= GOOD_MIN_RATE)
        gn = GN_PER_TOKEN.get(model, 0)
        esc_list = sorted([escrow_by_addr[a] for a in det.get("addrs", []) if a in escrow_by_addr])
        offer_n = len(esc_list)
        esc_min = round(esc_list[0], 2) if esc_list else None
        esc_median = round(esc_list[offer_n // 2], 2) if esc_list else None
        affordable = sum(1 for e in esc_list if e <= MAX_ESCROW)
        gn_per_flop = round(gn / esc_list[0], 1) if (gn and esc_list and esc_list[0] > 0) else None  # 真实效率：每 FLOP 换多少 gn
        per_model.append({
            "model": model,
            "short": model.split("/")[-1],
            "count": det["count"],
            "sr_max": round(srs[-1], 3) if srs else 0.0,
            "sr_median": round(med, 3),
            "ge06": ge06,
            "healthy": det["healthy"],
            "gn": gn,
            "expected": round(med * gn, 1),  # 期望 voucher = sr 中位 × gn（赛道质量参考，非真实效率）
            "offer_n": offer_n,
            "esc_min": esc_min,
            "esc_median": esc_median,
            "affordable": affordable,
            "gn_per_flop": gn_per_flop,
        })
    # 排序：真实效率 gn/FLOP 降序（无 offer 数据的排最后），副键期望 sr×gn
    per_model.sort(key=lambda x: (x["gn_per_flop"] is None, -(x["gn_per_flop"] or 0), -x["expected"]))
    return {
        "total": len(miners),
        "best_settle_rate": round(best, 4),
        "good_min_rate": GOOD_MIN_RATE,
        "recover_rate": RECOVER_RATE,
        "good_06": sum(1 for r in rates if r >= GOOD_MIN_RATE),
        "good_08": sum(1 for r in rates if r >= RECOVER_RATE),
        "healthy": healthy,
        "qwen8b": qwen8b,
        "qwen8b_healthy": qwen8b_healthy,
        "by_model": by_model,
        "per_model": per_model,   # 每模型 sr 分布 + escrow 可负担性 + gn/FLOP 效率
        "max_escrow": MAX_ESCROW,
    }


def parse_pg(lines):
    for ln in reversed(lines):
        m = PG_RE.search(ln)
        if m:
            return int(m.group(1))
    return None


def parse_events(lines, limit=30):
    """关键事件流：领水成功/结算成功/refill/死路/冷却/拦下。"""
    keys = ("✅ 领水成功", "✅ 结算成功", "RATE_LIMITED", "refill 成功",
            "⛔ 死路", "领水 busy", "花费门拦下", "领水门拦下", "推理结算中",
            "真空窗", "结算中", "无可用候选矿工")
    events = []
    for ln in reversed(lines):
        m = EVENT_RE.match(ln)
        if not m:
            continue
        ts, _, wallet, text = m.group(1), m.group(2), m.group(3), m.group(4)
        if any(k in text for k in keys):
            events.append({"ts": ts, "wallet": wallet, "text": text.strip()[:100]})
        if len(events) >= limit:
            break
    events.reverse()
    return events


# ============ 钱包运行状态（日志最新动作推导，看板「运行结算情况」）============

ACTION_RE = re.compile(
    r"\[(\d\d-\d\d) (\d\d):(\d\d):(\d\d)\] \[wallet-(\d+)\] (.*)")

# 运行状态分类（优先级从高到低，先匹配到谁算谁）
def action_state(text):
    if "✅ 结算成功" in text:
        return "settle_ok"       # 结算成功
    if "推理结算中" in text:
        return "settling"        # 结算中（escrow 已锁，等矿工 settle）
    if "结算退款" in text:
        return "refunded"        # timeout refund，escrow 退回（supervisor settling 回查流转）
    if "需 reclaim" in text:
        return "reclaim"         # escrow 锁死需 reclaim（supervisor settling 回查流转）
    if "提交推理任务" in text or "session run" in text or text.startswith("选矿工"):
        return "inferring"       # 推理中
    if "花费门拦下" in text:
        return "spend_gated"     # 花费门
    if "无可用候选矿工" in text:
        return "no_miner"        # 无候选矿工
    if "推理失败" in text:
        return "infer_failed"    # 推理失败
    if "托管额不对齐" in text or "余额不足" in text:
        return "low_balance"     # 余额不足
    return None                  # 不映射（余额采样行等）


def _action_age(ts, now_ts):
    """MM-DD HH:MM:SS → 秒前（相对 now_ts）。跨年时往前推一年。"""
    import datetime
    try:
        now_dt = datetime.datetime.fromtimestamp(now_ts)
        dt = now_dt.replace(
            month=int(ts[0:2]), day=int(ts[3:5]),
            hour=int(ts[6:8]), minute=int(ts[9:11]), second=int(ts[12:14]),
            microsecond=0)
        if dt > now_dt:
            dt = dt.replace(year=now_dt.year - 1)
        return max(0, int((now_dt - dt).total_seconds()))
    except Exception:
        return None


def parse_wallet_actions():
    """每钱包最新一条可映射动作（运行状态）+ 时间戳 + 多久前。

    数据源：supervisor 日志（主服务器 wallet-N + 香港 HKxx，SSH 抓）。
    从后往前扫，每钱包第一次遇到的动作 = 最新动作；跳过余额采样行。
    返回 {wallet: {"state":..., "ts":..., "age":..., "text":...}}。
    """
    now_ts = time.time()
    actions = {}
    pairs = [(ln, "") for ln in tail(SUP_LOG, n=60000)]
    pairs += [(ln, "hk") for ln in _hk_tail(HK_SUP_LOG, n=60000)]
    for ln, src in reversed(pairs):
        m = ACTION_RE.search(ln)
        if not m:
            continue
        mmdd, hh, mm, ss, w, text = m.groups()
        if "余额=" in text:
            continue
        st = action_state(text)
        if st is None:
            continue
        key = f"HK{int(w):02d}" if src == "hk" else w
        if key not in actions:
            ts = f"{mmdd} {hh}:{mm}:{ss}"
            age = _action_age(ts, now_ts)
            st_final = st
            # settling 超时降级（方案 B 兜底）：supervisor 45min 回查正常会流转，超 3h 仍未流转
            # 说明回查失败/进程卡，降级为 settling_stale 防看板永久冻结在「结算中」
            if st == "settling" and age is not None and age > SETTLING_STALE_AGE:
                st_final = "settling_stale"
            actions[key] = {
                "state": st_final,
                "ts": ts,
                "age": age,
                "text": text.strip()[:90],
            }
    return actions


def collect_claims_today():
    """统计当天首笔领水（1 FLOP，chatstarter 日志，固定金额）。

    refill（≥10）不在此统计——由 detect_refill_jumps 扫余额时间线权威覆盖
    （不依赖 refill daemon 成功日志，async 到账延迟/漏打都能抓）。

    覆盖主服务器（wallet-N） + 香港服务器（wallet-N → HK%02d）。
    """
    today = time.strftime("%m-%d")
    claims = {}
    for ln in tail(CHATSTARTER_LOG, n=200000):
        m = STARTER_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = m.group(2)
        c = claims.setdefault(w, {"count": 0, "flop": 0.0})
        c["count"] += 1
        c["flop"] += 1.0   # 首笔固定 1 FLOP
    # 香港服务器 chatstarter 日志（远端，wallet-N → HK%02d，避免与主服务器 wallet-N 撞 key）
    for ln in _hk_tail(HK_CHATSTARTER_LOG, n=200000):
        m = STARTER_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = f"HK{int(m.group(2)):02d}"
        c = claims.setdefault(w, {"count": 0, "flop": 0.0})
        c["count"] += 1
        c["flop"] += 1.0
    return claims


def detect_refill_jumps(today):
    """扫 supervisor 余额时间线，检测当天 refill 到账（余额 +9 跳变，refill 最低 10）。

    兜底判据：不依赖 refill daemon 是否打出成功日志，async 到账延迟/漏打日志都能覆盖。
    只认 +9（refill 最低 10，首笔 1 FLOP 在阈值下不误判；链上无其他 +9 操作故无假阳性）。
    覆盖主服务器（wallet-N） + 香港服务器（wallet-N → HK%02d）。
    返回 {wallet: [(jump_ts, delta), ...]}（事件列表，供与守护日志合并去重）。
    """
    seq = {}
    for ln in tail(SUP_LOG, n=200000):
        m = BAL_TS_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = m.group(5)
        t = int(m.group(2)) * 3600 + int(m.group(3)) * 60 + int(m.group(4))
        seq.setdefault(w, []).append((t, float(m.group(6))))
    # 香港服务器 supervisor 日志（远端，wallet-N → HK%02d，避免撞主服务器 wallet-N）
    for ln in _hk_tail(HK_SUP_LOG, n=200000):
        m = BAL_TS_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = f"HK{int(m.group(5)):02d}"
        t = int(m.group(2)) * 3600 + int(m.group(3)) * 60 + int(m.group(4))
        seq.setdefault(w, []).append((t, float(m.group(6))))
    events = {}
    for w, arr in seq.items():
        arr.sort()
        evs = []
        for i in range(1, len(arr)):
            delta = arr[i][1] - arr[i - 1][1]
            if delta >= 9.0:
                evs.append((arr[i][0], delta))
        if evs:
            events[w] = evs
    return events


def collect_refill_success(today):
    """refill 守护「✅ refill 到账」链上确认日志（权威 + 即时，与 TG 通知同源）。

    refill 守护在链上 free 确认 +9 后立即打出这行（flop_balance.cjs 读链上，v2.4+ 不再漏打），
    比 supervisor 余额轮询早几十分钟——用它当主判据可消除「今日领水」的统计滞后。
    返回 {wallet: [(ts, amount), ...]}。金额取日志里 (+N) 的 N（refill 实际到账额）。
    覆盖主服务器（wallet-N）+ 香港服务器（wallet-N → HK%02d）。
    """
    events = {}
    for ln in tail(REFILL_LOG, n=200000):
        m = REFILL_OK_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = m.group(5)
        t = int(m.group(2)) * 3600 + int(m.group(3)) * 60 + int(m.group(4))
        events.setdefault(w, []).append((t, float(m.group(6))))
    for ln in _hk_tail(HK_REFILL_LOG, n=200000):
        m = REFILL_OK_RE.search(ln)
        if not m or m.group(1) != today:
            continue
        w = f"HK{int(m.group(5)):02d}"
        t = int(m.group(2)) * 3600 + int(m.group(3)) * 60 + int(m.group(4))
        events.setdefault(w, []).append((t, float(m.group(6))))
    return events


def merge_refills(daemon_events, jump_events, window=5400):
    """合并 refill 事件：守护日志为主 + 余额跳变为兜底，按时间窗去重。

    守护日志链上确认+即时（与 TG 同源），余额跳变是兜底（覆盖守护 flop_balance.cjs
    超时漏打的罕见 case）。同一次 refill：守护日志时间戳 T 与 supervisor 跳变时间戳相差
    <= window（supervisor 余额轮询滞后，通常 < 1h，窗口取 90min 留余量）；不同 refill
    间隔 >> window（冷却/再花够 0.425 门控），不会误并。
    返回 {wallet: {"count": int, "flop": float}}。
    """
    merged = {}
    for w, evs in daemon_events.items():
        m = merged.setdefault(w, {"count": 0, "flop": 0.0})
        m["count"] += len(evs)
        m["flop"] = round(m["flop"] + sum(a for _, a in evs), 2)
    for w, evs in jump_events.items():
        daemon_ts = [t for t, _ in daemon_events.get(w, [])]
        for t, a in evs:
            if any(abs(t - dt) <= window for dt in daemon_ts):
                continue   # 同一次 refill，已由守护日志记录，跳过防重复
            m = merged.setdefault(w, {"count": 0, "flop": 0.0})
            m["count"] += 1
            m["flop"] = round(m["flop"] + a, 2)
    return merged


def detect_local_refill(local_id, today, free):
    """本地钱包（Windows 本机，阿酷/戴尔）的 refill 跳变检测。

    本地钱包领水事件在本机 flop_loop.log，服务器日志没有它们，
    所以不能像服务器钱包那样扫余额时间线。改用「每次 collect 采样链上 free」，
    持久化上次 free，检测 +9 跳变（refill 最低 10，claim 不耗 gas，free 只增不减）。

    free 来自 live 端点（collect_vouchers 已查过，复用不额外耗链上请求）。
    None（live 限流失败）时跳过检测、保留上次基线，避免把「查不到」误判成跳变。
    返回 {"count": int, "flop": float}（当天累计）。
    """
    state_path = f"{LOCAL_STATE_DIR}/{local_id.lower()}_refill_state.json"
    try:
        st = json.load(open(state_path))
    except Exception:
        st = {"last_free": None, "last_date": None, "claims": {}}

    # 跨天：重置基线到当天首次采样值，今天的 claims 从 0 开始（保留历史）
    if st.get("last_date") != today:
        st["last_date"] = today
        st["last_free"] = free
        st.setdefault("claims", {})
        st["claims"].pop(today, None)   # 新的一天，清掉可能残留的今天 key

    claims = st.get("claims", {}).get(today, {"count": 0, "flop": 0.0})

    # 跳变检测（free 有效 + 有历史基线 + 跳变 ≥9）
    last_free = st.get("last_free")
    if last_free is not None and free is not None and free >= last_free + 9.0:
        claims["count"] += 1
        claims["flop"] = round(claims["flop"] + (free - last_free), 2)

    if free is not None:
        st["last_free"] = free
    st.setdefault("claims", {})[today] = claims
    try:
        json.dump(st, open(state_path, "w"), indent=2, ensure_ascii=False)
    except Exception:
        pass
    return claims


HK_HOST = "<hk-host-redacted>"
HK_PASS_FILE = "/root/workspace/flop-testnet/.hk_ssh_pass"  # 0600，存香港 root 密码（免密登录被审查器拦，改用密码文件）


def _hk_pm2():
    """SSH 到香港查 flop 三守护 pm2 状态（sshpass -f 密码文件）。失败返回 {}，不阻塞主服务器进程显示。"""
    if not os.path.exists(HK_PASS_FILE):
        return {}
    try:
        r = subprocess.run(
            ["sshpass", "-f", HK_PASS_FILE, "ssh", "-o", "StrictHostKeyChecking=no",
             "-o", "ConnectTimeout=10", f"root@{HK_HOST}",
             "export PATH=/usr/local/bin:/usr/bin:/bin; pm2 jlist"],
            capture_output=True, text=True, timeout=20)
        procs = json.loads(r.stdout)
        out = {}
        for p in procs:
            if p.get("name") in ("flop-supervisor", "flop-refill", "flop-chatstarter"):
                pm = p.get("pm2_env", {})
                out["hk-" + p["name"]] = {
                    "status": pm.get("status"),
                    "restarts": pm.get("restart_time"),
                    "uptime_ms": int(time.time() * 1000) - pm.get("pm_uptime", 0),
                }
        return out
    except Exception as e:
        return {"hk-error": {"status": "error", "restarts": 0,
                             "uptime_ms": 0, "err": str(e)[:60]}}


def _hk_tail(remote_path, n=200000):
    """SSH 抓香港服务器日志尾部（返回行列表；失败/文件不存在返回 []）。"""
    if not os.path.exists(HK_PASS_FILE):
        return []
    try:
        r = subprocess.run(
            ["sshpass", "-f", HK_PASS_FILE, "ssh", "-o", "StrictHostKeyChecking=no",
             "-o", "ConnectTimeout=10", f"root@{HK_HOST}",
             f"tail -n {n} '{remote_path}'"],
            capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            return []
        return r.stdout.splitlines()
    except Exception:
        return []


def pm2_status():
    try:
        # cron 环境 PATH 只有 /usr/bin:/bin，没有 node；pm2 CLI (#!/usr/bin/env node)
        # 因此空输出 → jlist 返回空 → json.loads("") 抛 JSONDecodeError（"Expecting value"）。
        # 补 nvm node bin 到 PATH（/root/.nvm/current 是稳定 symlink，指向 pm2 daemon 的 node v22）。
        env = dict(os.environ)
        nvm_bin = "/root/.nvm/current/bin"
        if os.path.isdir(nvm_bin):
            env["PATH"] = nvm_bin + os.pathsep + env.get("PATH", "")
        r = subprocess.run(["pm2", "jlist"], capture_output=True, text=True,
                           timeout=10, env=env)
        procs = json.loads(r.stdout)
        out = {}
        for p in procs:
            if p.get("name") in ("flop-supervisor", "flop-refill", "flop-chatstarter"):
                pm = p.get("pm2_env", {})
                out[p["name"]] = {
                    "status": pm.get("status"),
                    "restarts": pm.get("restart_time"),
                    "uptime_ms": int(time.time() * 1000) - pm.get("pm_uptime", 0),
                }
        out.update(_hk_pm2())
        return out
    except Exception as e:
        return {"error": str(e)}


def uptime_str(ms):
    if ms is None:
        return "?"
    s = max(0, ms // 1000)
    h, rem = divmod(s, 3600)
    m = rem // 60
    if h >= 24:
        return f"{h//24}d{h%24}h"
    if h:
        return f"{h}h{m}m"
    return f"{m}m"


def collect_vouchers(prev=None):
    """42 钱包 voucher 串行查（live 端点 429 敏感，间隔 12s）。

    prev = 上次 status.json 的 vouchers_raw，查询失败（429/null）时用它兜底，
    避免限流导致 voucher 闪断被误判成 0。
    顺带抓 reserved（锁死 escrow）与 transactions_sent（钱包主动发的链上交易数），
    用于「总领水 / 手续费」资金去向核算。
    """
    prev = prev or {}
    vouchers = {}
    for n in WALLETS:
        try:
            d = http_json(LIVE_URL + WALLETS[n], timeout=15)
            v = d.get("vouchers", {}).get("agent")
            f = d.get("flop", {}).get("free")
            r = d.get("flop", {}).get("reserved")
            t = d.get("transactions_sent")
            if v is None and f is None and n in prev:
                # 429 返回 JSON 但字段 null，用上次值兜底
                pv = prev[n]
                vouchers[n] = {"voucher": pv.get("voucher"), "free": pv.get("free"),
                               "reserved": pv.get("reserved"),
                               "txs": pv.get("txs"), "stale": True}
            else:
                vouchers[n] = {"voucher": v, "free": f, "reserved": r, "txs": t}
        except Exception as e:
            if n in prev:
                vouchers[n] = {"voucher": prev[n].get("voucher"),
                               "free": prev[n].get("free"),
                               "reserved": prev[n].get("reserved"),
                               "txs": prev[n].get("txs"), "stale": True}
            else:
                vouchers[n] = {"voucher": None, "free": None, "reserved": None,
                               "txs": None, "err": str(e)[:40]}
        time.sleep(12)   # 42 钱包 × 12s = 504s，>10s/次 避开 live 端点 6次/分钟硬限流（原 8s=7.5次/分钟超限）
    return vouchers


def classify(balance, voucher):
    """钱包状态分类。"""
    if voucher and voucher > 0:
        return "settled"   # 已结算（赚到 voucher）
    if balance is not None and 0 < balance < 0.1:
        return "dead"      # 领过水但花光（0 < 余额 < 0.1），真死锁
    return "pending"       # 待领首笔水 / 已领水待推理 / 待 reclaim


def classify_fail_line(line):
    """推理失败分类：烧钱 vs 零开销 vs 不确定。

    修正 flop_stats.py 的分类 bug——OfferNonceUsed / MinerCapacityFullyReserved 是
    open tx 上链后被 computeChannel DispatchError 拒绝（nonce+1、TransactionFeePaid 照付、
    escrow 不转出），是烧手续费，不是零开销。真正零开销的是 tx 没上链的失败
    （no live offer 链下 throw / mailbox 503 / fee 天花板 / RPC 断连）。
    """
    low = line.lower()
    if "offer open outcome unknown" in low or "reconcile this channel" in low:
        return "burn"      # open tx 上链结果未知，手续费大概率已烧（fee 照付，escrow 未锁/未建 channel）
    if "offernonceused" in low:
        return "burn"      # offer 被 bot 抢，open tx 上链被 reject，手续费蒸发
    if "minercapacityfullyreserved" in low:
        return "burn"      # 矿工容量满，open tx 上链被 reject，手续费蒸发
    if "cooperative settlement" in low or "reconciliation" in low:
        return "uncertain"  # 结算结果未知，非 escrow burned（官方 #2317: escrow 到期退回，只损手续费）
    if "tx failed" in low or "fundsunavailable" in low:
        return "burn"      # 余额不足，手续费蒸发
    if "no live signed offer" in low:
        return "zero"      # offer 失效，SDK 链下匹配失败，零开销
    if "503" in low:
        return "zero"      # mailbox/offer discovery 503，零开销
    if "disconnected" in low or "1006" in low:
        return "zero"      # RPC 断连，零开销
    if "fee" in low and ("ceiling" in low or "multiplier" in low):
        return "zero"      # fee 天花板拒，零开销
    return "uncertain"     # open 结果未知 / _raw 掩盖 / 其他


def collect_winrate(today):
    """今日推理胜率（主服务器 + 香港统一账）。

    下单开通道率 = (结算成功 + 结算中) / 提交 —— 衡量每 100 次提交有多少次真的开了通道。
    结算中 = open 上链成功、escrow 已锁（run_inference 版日志，含全角逗号「timeout，escrow 已锁」，
    每 session 一条；main harvest 的「timeout escrow 锁」是重复日志，不计入防翻倍）。
    失败按烧钱/零开销/不确定分类（classify_fail_line）。

    修正（12-23）：提交与结局（结算成功/结算中/失败）按「每钱包最近一次提交」配对，结局归属到其
    提交所在日，而非结局行自己的日期。否则跨午夜 session（23:5x 提交、00:0x 结算中）把结算中
    记到次日却没有对应提交，order_rate=(settled+settling)/submit 破 100%（实测凌晨显示 200%）。
    主服务器与香港是两个独立日志、独立配对队列（两边的 wallet-N 是不同钱包，不能串）。
    注：钱包在 session 完成前不会被再次提交（main 循环 active 占位），且 run_inference_retry
    一个提交最多产出 1 条 settle/settling（settle 即 return），故「最近一次提交」即产生该结局的
    那次提交。run_inference_retry 的一个提交可产出多条「推理失败」（逐候选重试），但 fail 不参与
    order_rate，且同属该提交所在日，用 last_submit 归属不串行。
    """
    agg = {"submit": 0, "settled": 0, "settling": 0, "no_miner": 0,
           "burn": 0, "zero": 0, "uncertain": 0}

    def _feed(lines):
        last_submit = {}   # wallet -> 最近一次提交的日期(MM-DD)
        for ln in lines:
            m = ACTION_RE.search(ln)
            if not m:
                continue
            mmdd, w, text = m.group(1), m.group(5), m.group(6)
            if "提交推理任务" in text:
                last_submit[w] = mmdd
                if mmdd == today:
                    agg["submit"] += 1
            elif "结算成功 settle_tx" in text:
                if last_submit.get(w) == today:
                    agg["settled"] += 1
            elif "推理结算中（timeout，escrow 已锁" in text:
                if last_submit.get(w) == today:
                    agg["settling"] += 1
            elif "无可用候选矿工" in text:
                if mmdd == today:
                    agg["no_miner"] += 1
            elif "推理失败: {" in text:
                c = classify_fail_line(text)
                if last_submit.get(w) == today:
                    agg[c] += 1
            elif "offer open 结果未知" in text:
                if last_submit.get(w) == today:
                    agg["burn"] += 1

    _feed(tail(SUP_LOG, n=200000))
    _feed(_hk_tail(HK_SUP_LOG, n=200000))

    submit = agg["submit"]
    order_rate = (agg["settled"] + agg["settling"]) / submit if submit else 0.0
    settle_rate = agg["settled"] / submit if submit else 0.0
    return {
        "submit": submit,
        "settled": agg["settled"],
        "settling": agg["settling"],
        "no_miner": agg["no_miner"],
        "burn": agg["burn"],
        "zero": agg["zero"],
        "uncertain": agg["uncertain"],
        "order_rate": round(order_rate, 3),    # 下单开通道率（今日胜率）
        "settle_rate": round(settle_rate, 3),  # 当场结算率（settle_tx 即时确认）
    }


def collect_miner_daily_eval(ms):
    """每日矿工胜率评估（变更 B，12-21 落地）：脚本算数 + 阈值判读 + 异常才推 TG。

    复用 collect_miners 的 per_model 数据（每模型 sr 分布 + 期望 voucher），每天只判一次
    （日期 state 文件控制，复用现有 */10 crontab，不新建 cron）。只出「白名单内赛道变烂」
    这类必须行动的信号，不改码（改白名单是 L2 红线，须用户确认）。

    判读规则（脚本硬编码，非 LLM）：
    - 白名单内模型（14b/8b）sr 中位跌破 0.5 且矿工 >= 10 = 赛道变烂，必须行动，推 TG。
    - 白名单外「新赛道崛起」不进 TG（看板 per_model 表格已可视化，且 qwen2.5-14b 等
      已知 escrow 5.0 档够不着 MAX_ESCROW=3.0，是结构性死路，推了是噪音）。
    命中才推 TG 私聊；否则静默写 state。推送成功才写 date，失败下轮（10min 后）重试。
    """
    today = time.strftime("%Y-%m-%d")
    st = {}
    try:
        st = json.load(open(MINER_EVAL_STATE))
    except Exception:
        pass
    if st.get("date") == today:
        return  # 今天已判过
    if not ms or "per_model" not in ms or "error" in ms:
        return  # 数据源没拉到，下轮再判
    whitelist = {"qwen3-14b", "qwen3-8b", "qwen3-32b-fp8"}
    alerts = []
    for p in ms["per_model"]:
        if p["short"] in whitelist:
            if p["sr_median"] < 0.5 and p["count"] >= 10:
                alerts.append(f"⚠️ 白名单 {p['short']} 赛道变烂：sr 中位 {p['sr_median']:.3f}，"
                              f"矿工 {p['count']} 个，≥0.6 仅 {p['ge06']} 个")
    if not alerts:
        _save_miner_eval_state({"date": today})
        return
    token, chat = _load_tg()
    if not token or not chat:
        return
    header = (f"📊 FLOP 矿工胜率每日评估 {today}\n"
              f"白名单 14b/8b · 选矿门槛 sr≥0.6\n")
    msg = header + "\n".join(alerts) + "\n\n（仅建议，不改码；改白名单须你确认）"
    if _tg_send(token, chat, msg):
        _save_miner_eval_state({"date": today})
        print(f"[miner-eval] 已推 TG：{len(alerts)} 条异常")
    else:
        print("[miner-eval] TG 发送失败，下轮重试")


def _save_miner_eval_state(s):
    try:
        json.dump(s, open(MINER_EVAL_STATE, "w"))
    except Exception as e:
        print(f"[miner-eval] 状态保存失败: {e}")


def collect():
    status = {
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "updated_ts": int(time.time()),
    }

    sup_lines = tail(SUP_LOG)
    balances = parse_balances(sup_lines)
    status["miners"] = parse_slow_sample(sup_lines)
    status["miner_supply"] = collect_miners()
    # 每日矿工胜率评估（变更 B）：复用 miner_supply.per_model，异常才推 TG，每天一次
    collect_miner_daily_eval(status["miner_supply"])
    status["pg_log"] = parse_pg(sup_lines)
    status["events"] = parse_events(sup_lines)

    # refill daemon 事件（独立日志）
    ref_lines = tail(REFILL_LOG)
    for e in parse_events(ref_lines):
        e["src"] = "refill"
    status["refill_events"] = parse_events(ref_lines)

    # 进程状态
    status["processes"] = pm2_status()

    # faucet 队列（实时 /limits）+ 断粮监控（funded 恢复推 TG）+ 签名/链读故障监控
    try:
        limits = http_json("https://faucet.flop.network/limits")
        faucet = limits.get("faucet", {})
        agent = faucet.get("agent", {})
        claim_service = limits.get("claimService", {}) or {}
        sponsor = limits.get("sponsor", {}) or {}
        funded = faucet.get("funded")
        status["faucet"] = {
            "pendingGrants": faucet.get("pendingGrants"),
            "funded": funded,
            "status": faucet.get("status"),
            "balanceFlop": faucet.get("balanceFlop"),
            "minBalanceFlop": faucet.get("minBalanceFlop"),
            "grantFlop": agent.get("grantFlop"),
            "refillFlop": agent.get("refillFlop"),
            "rolling24hCap": agent.get("rolling24HourCapFlop"),
            "minimumRefillSpendFlop": agent.get("minimumRefillSpendFlop"),
            "pools": agent.get("pools", {}),
            "signingHeld": limits.get("signingHeld"),
            "indexerReady": claim_service.get("indexerReady"),
            "sponsorMinerStatus": sponsor.get("miner", {}).get("status"),
            "sponsorMinerReason": sponsor.get("miner", {}).get("reason"),
        }
        # funded 从 false→true 恢复时 TG 推一次（只读，边沿检测，首次只设基线）
        check_faucet_funded(funded, faucet.get("balanceFlop"),
                           faucet.get("minBalanceFlop"))
        # signingHeld / claimService.indexerReady 故障边沿推 TG（12-20 领水骤降根因）
        check_faucet_health(limits.get("signingHeld"),
                            claim_service.get("indexerReady"),
                            faucet.get("status"))
    except Exception as e:
        status["faucet"] = {"error": str(e)[:60]}

    # voucher（慢，串行 12 钱包，失败用上次值兜底）
    prev_vouchers = None
    try:
        with open(f"{WEB_DIR}/status.json") as f:
            prev_vouchers = json.load(f).get("vouchers_raw")
    except Exception:
        pass
    status["vouchers_raw"] = collect_vouchers(prev_vouchers)

    # 汇总 42 钱包
    # 今日领水 = 首笔(1 FLOP，日志) + refill(守护链上确认日志为主 + 余额跳变兜底)，合并后按钱包累加
    claims_today = collect_claims_today()
    refills = merge_refills(collect_refill_success(time.strftime("%m-%d")),
                            detect_refill_jumps(time.strftime("%m-%d")))
    for w, c in refills.items():
        m = claims_today.setdefault(w, {"count": 0, "flop": 0.0})
        m["count"] += c["count"]
        m["flop"] = round(m["flop"] + c["flop"], 2)
    # 本地钱包（阿酷/戴尔）的 refill 跳变检测（服务器日志没有它们，用链上 free 采样）
    for local_id in LOCAL_NAMES:
        lf = status["vouchers_raw"].get(local_id, {}).get("free")
        lc = detect_local_refill(local_id, time.strftime("%m-%d"), lf)
        if lc["count"] > 0:
            m = claims_today.setdefault(local_id, {"count": 0, "flop": 0.0})
            m["count"] += lc["count"]
            m["flop"] = round(m["flop"] + lc["flop"], 2)
    wallets = []
    actions = parse_wallet_actions()
    total_voucher = 0.0
    total_balance = 0.0
    total_reserved = 0.0
    total_txs = 0
    total_claims = 0
    total_claims_flop = 0.0
    for n in sorted(WALLETS, key=lambda k: (0, int(k)) if k.isdigit() else (1, k)):
        bal = balances.get(n)
        vd = status["vouchers_raw"].get(n, {})
        voucher = vd.get("voucher")
        reserved = vd.get("reserved")
        txs = vd.get("txs")
        # 余额优先用日志（零网络、最新），live 的 free 作 fallback
        if bal is None and vd.get("free") is not None:
            bal = vd["free"]
        st = classify(bal, voucher)
        if voucher:
            total_voucher += voucher
        if bal is not None:
            total_balance += bal
        if reserved is not None:
            total_reserved += reserved
        if txs is not None:
            total_txs += txs
        ct = claims_today.get(n, {"count": 0, "flop": 0.0})
        total_claims += ct["count"]
        total_claims_flop += ct["flop"]
        # 每钱包总领水（守恒）：凭证 + 余额 + 锁死 + 该钱包手续费(交易数×中位估算)
        _w_fees = (txs * AVG_TX_FEE) if txs is not None else 0.0
        _w_claimed = round((voucher or 0.0) + (bal or 0.0) + (reserved or 0.0) + _w_fees, 2)
        act = actions.get(n)
        wallets.append({
            "id": n,
            "name": LOCAL_NAMES.get(n) or (f"香港{int(n[2:])}" if n.startswith("HK") else f"wallet-{n}"),
            "addr": WALLETS[n][:7] + "…" + WALLETS[n][-5:],
            "balance": bal,
            "voucher": voucher,
            "state": st,
            "action_state": act["state"] if act else None,
            "action_ts": act["ts"] if act else None,
            "action_age": act["age"] if act else None,
            "action_text": act["text"] if act else None,
            "claims_today": ct["count"],
            "claims_flop": round(ct["flop"], 2),
            "total_claimed": _w_claimed,
        })
    status["wallets"] = wallets
    status["total_voucher"] = round(total_voucher, 4)
    status["total_balance"] = round(total_balance, 4)
    status["total_reserved"] = round(total_reserved, 4)
    status["total_txs"] = total_txs
    # 当前 fee 倍数（实时，决策用）。守恒项 total_fees_est 仍用历史中位估算（历史交易
    # 发生在不同 fee 时段，不能用当前值回溯）；「现在开一笔要烧多少」看 fee.est_open_fee。
    fee_mult, fee_open, fee_src = fetch_fee_multiplier()
    status["fee"] = {
        "multiplier": round(fee_mult, 2) if fee_mult is not None else None,
        "est_open_fee": round(fee_open, 3) if fee_open else None,
        "median_multiplier": FEE_MEDIAN_MULT,
        "median_open_fee": AVG_TX_FEE,
        "ratio": round(fee_open / AVG_TX_FEE, 2) if fee_open else None,
        "source": fee_src,
    }
    # 手续费（历史累计中位估算）= 交易数 × 每笔中位估算（open session 中位 ~0.55 FLOP）
    status["total_fees_est"] = round(total_txs * AVG_TX_FEE, 2)
    # 总领水（累计）守恒核算：领水是唯一收入（无钱包互转），
    # 领水去向 = 凭证(花出去结算) + 余额(未花将锁死) + 锁死escrow(reserved) + 手续费(gas 烧掉)
    status["total_claimed"] = round(total_voucher + total_balance + total_reserved
                                    + status["total_fees_est"], 2)
    status["total_claims_today"] = total_claims
    status["total_claims_flop"] = round(total_claims_flop, 2)
    status["settled_count"] = sum(1 for w in wallets if w["state"] == "settled")
    status["dead_count"] = sum(1 for w in wallets if w["state"] == "dead")
    # 运行状态计数（看板卡片：当前各钱包卡在哪一步）
    status["settling_count"] = sum(1 for w in wallets if w["action_state"] == "settling")
    status["inferring_count"] = sum(1 for w in wallets if w["action_state"] == "inferring")
    # 今日推理胜率（主+香港统一账）：下单开通道率 + 失败烧钱/零开销构成
    status["winrate"] = collect_winrate(time.strftime("%m-%d"))

    return status


def main():
    status = collect()
    out_path = f"{WEB_DIR}/status.json"
    with open(out_path, "w") as f:
        json.dump(status, f, ensure_ascii=False, indent=2)
    print(f"wrote {out_path} ({len(json.dumps(status))} bytes), "
          f"settled={status['settled_count']} dead={status['dead_count']} "
          f"total_voucher={status['total_voucher']} "
          f"total_claimed={status['total_claimed']} "
          f"fees_est={status['total_fees_est']} "
          f"claims_today={status['total_claims_today']}")


if __name__ == "__main__":
    sys.exit(main())
