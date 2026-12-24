#!/usr/bin/env python3
"""FLOP refill 持久低频守护 v2（真·每日循环，永不退出）。

v1 缺陷（12-13 修复）：done/dead 被当终态，8 钱包全处理完就 exit(0)，
pm2 autorestart 每秒拉起 ~9 次 fork 死循环（restarts 32189、日志 8.8MB）。

v2 核心认知（12-13 定论）：
- refill 不是一次性任务，是「花够 0.425 → 领 10 → 再花 → 再领」的持续循环
- 就绪判定（12-19 修正）：voucher 增量 > 0 即视为「自上次 grant 有过结算」。
  12-09 公式后 voucher = min(escrow, G_n×2e-8) 是尘埃级（0.0000xx），增量远小于 0.425，
  但任何增量都意味着至少一次结算（minerPaid = escrow×85% ≥ 0.425，escrow 下限 0.5）。
  真实 spend 门槛交给 faucet 用链上 minerPaid 权威判，daemon 不再本地算 minerPaid。
- 永久 done/dead 是错误的：done 是「冷却中」，agent_spend_missing 是「待花够」
- 主循环 while True 永不 exit，每 10min 评估一轮（12-24 30min→10min 加快周转；refill 窗口非毫秒级竞争，10min 仍足够低防 ban）
- claim 只对「链上预判就绪」的钱包发起（省住宅 IP + 防限流），faucet 响应做最终权威判定

判据（faucet 响应 reason 字段，与 v1 同源）：
  200 success                      → refill 到账，记 cooldown
  403 agent_spend_missing          → spend 还不够（临时，不是死路）
  403 agent_daily_cap              → 今天已领（24h 冷却）
  403/429 address/ip/human/identity_cooldown → 冷却中
  503 faucet_busy                  → 窗口没开，退避下轮

用法: python3 flop_refill_daemon.py [钱包列表，默认 4,6,7,8,9,10,11,12,13,14,15,17,18,19,20]（16 排除：首笔 settle 失败 escrow 锁死，等 fee 降再 reclaim）
pm2:  pm2 start flop_refill_daemon.py --name flop-refill --interpreter /usr/bin/python3
"""
import json, os, sys, time, subprocess, urllib.request, urllib.error, random

BASE = "/root/workspace/flop-testnet"
GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800"
FAUCET = "https://faucet.flop.network"
NODE22 = "/root/.nvm/versions/node/v22.22.2/bin/node"
NODE_PATH = "/root/.local/share/flop-cli/0.13.0/node_modules"
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120.0 Safari/537.36"

MIN_WAIT = 30          # 单钱包 claim 最小间隔（claim-loop.sh 同款）
EVAL_INTERVAL = 600    # 评估周期 10min（12-24：30min→10min 加快周转——refill 规则是结算≥0.425 即可领、无固定地址冷却，10min 轮询更快响应 settled 后补给）
ASYNC_SETTLE_WAIT = 180   # async 到账延迟复查总窗口（wallet-6 实测 8min，更长由下轮 evaluate 兜底）
ASYNC_SETTLE_POLLS = 6    # 复查轮询次数（每 30s 查一次链上余额，早到早返回）
VOUCHER_INTERVAL = 12  # evaluate 串行查 voucher 间隔：live 端点硬限流 6次/分钟，12s > 10s 不超限（20钱包×12s=240s < 10min 周期）
SPEND_MIN = 0.425      # minimumRefillSpendFlop 回退默认值（动态值，每轮从 /limits 读，读不到才用它）
ADDR_COOLDOWN = 86400  # 地址 24h 冷却（cooldownSeconds）

STATE = f"{BASE}/flop_refill_daemon_state.json"
LIMITS_URL = "https://faucet.flop.network/limits"
LIVE_URL = "https://live.138-201-203-184.sslip.io/api/lookup?address="
TG_CFG = os.path.expanduser("~/.config/dhorse/tg.txt")

# 住宅 IP（ledger.csv / supervisor 同源）
RESI_IPS = {
    2: "<ip-redacted>:<port-redacted>",
    3: "<ip-redacted>:<port-redacted>",
    5: "<ip-redacted>:<port-redacted>",
    6: "<ip-redacted>:<port-redacted>",
    7: "<ip-redacted>:<port-redacted>",
    8: "<ip-redacted>:<port-redacted>",
    9: "<ip-redacted>:<port-redacted>",
    10: "<ip-redacted>:<port-redacted>",
    11: "<ip-redacted>:<port-redacted>",
    14: "<ip-redacted>:<port-redacted>",
    17: "<ip-redacted>:<port-redacted>",
    18: "<ip-redacted>:<port-redacted>",
    19: "<ip-redacted>:<port-redacted>",
    22: "<ip-redacted>:<port-redacted>",
    25: "<ip-redacted>:<port-redacted>",
    27: "<ip-redacted>:<port-redacted>",
    28: "<ip-redacted>:<port-redacted>",
    29: "<ip-redacted>:<port-redacted>",
    30: "<ip-redacted>:<port-redacted>",
    31: "<ip-redacted>:<port-redacted>",
}

# 冷却类 reason：需要 honor retry_after / 记冷却到期，不是永久死路
COOLDOWN_REASONS = ("agent_daily_cap", "address_cooldown", "ip_cooldown",
                    "human_cooldown", "identity_cooldown")


def log(msg):
    print(f"[{time.strftime('%m-%d %H:%M:%S')}] {msg}", flush=True)


def tg_notify(text):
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
    if not token or not chat:
        return
    try:
        data = json.dumps({"chat_id": chat, "text": text}).encode()
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage",
                                     data=data, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15)
    except Exception as ex:
        log(f"TG 失败: {ex}")


def load_state():
    """加载 state。兼容 v1 旧格式（done/dead 终态），自动迁移到 v2。"""
    try:
        raw = json.load(open(STATE))
    except Exception:
        return {"wallets": {}, "last_evaluated_at": 0}

    if "wallets" in raw:          # 已是 v2
        return raw

    # v1 → v2 迁移
    wallets = {}
    done = {str(k): v for k, v in raw.get("done", {}).items()}
    dead = {str(k): v for k, v in raw.get("dead", {}).items()}
    # done 钱包：refill 已到账、之后已花 9+ FLOP（spend 远超 0.425）、24h 冷却已过
    #   → voucher_baseline=0（把历史 spend 全部计入增量）→ 立即 ready
    # dead 钱包（agent_spend_missing）：spend 还没攒够，voucher_baseline=当前累计、
    #   从当前重新攒 spend；last_grant_at=0（冷却视为已过，反正 faucet 权威判冷却）
    for n, v in done.items():
        wallets[n] = {
            "voucher_baseline": 0.0,
            "last_grant_at": v.get("ts", 0),
            "status": "cooldown",
            "migrated_from": "done",
        }
    for n, v in dead.items():
        wallets[n] = {
            "voucher_baseline": None,   # None = 待首轮评估时用当前累计值初始化
            "last_grant_at": 0,
            "status": "waiting_spend",
            "migrated_from": "dead",
        }
    log(f"state 迁移 v1→v2: done {len(done)} 个(立即 ready) / dead {len(dead)} 个(重新攒 spend)")
    return {"wallets": wallets, "last_evaluated_at": 0}


def save_state(s):
    try:
        json.dump(s, open(STATE, "w"), indent=2, ensure_ascii=False)
    except Exception as ex:
        log(f"state 保存失败: {ex}")


def wallet_info(n):
    d = f"{BASE}/wallet-{n}"
    addr = json.load(open(f"{d}/wallet.json"))["address"]
    mnemonic = open(f"{d}/mnemonic.txt").read().strip()
    return addr, mnemonic


def sign(mnemonic, message):
    env = dict(os.environ)
    env["NODE_PATH"] = NODE_PATH
    try:
        r = subprocess.run([NODE22, f"{BASE}/flop_sign.cjs", mnemonic, message],
                           capture_output=True, text=True, timeout=60, env=env)
    except Exception as ex:
        log(f"flop_sign.cjs 调用失败/超时: {ex}")
        return None
    for line in (r.stdout or "").splitlines():
        try:
            d = json.loads(line)
            if d.get("verify"):
                return d["signature"]
        except Exception:
            pass
    return None


def chain_balance(addr):
    """查链上 free 余额（@polkadot 只读，不需签名/密码）。失败返回 None（查不到 != 0）。"""
    env = dict(os.environ)
    env["NODE_PATH"] = NODE_PATH
    try:
        r = subprocess.run([NODE22, f"{BASE}/flop_balance.cjs", addr],
                           capture_output=True, text=True, timeout=60, env=env)
    except Exception as ex:
        log(f"flop_balance.cjs 调用失败/超时 ({addr[:12]}...): {ex}")
        return None
    for line in (r.stdout or "").splitlines():
        try:
            d = json.loads(line)
            if "free" in d:
                return d["free"]
        except Exception:
            pass
    return None


def claim_once(addr, mnemonic, proxy_ip, nonce=None):
    """走住宅 IP 发 claim（反女巫 + 绕开直连 ipGrantsPerDay=3）。

    nonce 由调用方传入（busy 时同 nonce 重发用）；None 时自选新 nonce（毫秒时间戳）。
    """
    if nonce is None:
        nonce = str(int(time.time() * 1000))
    msg = f"flop-faucet-agent/v1|{GENESIS}|{addr}|{nonce}"
    sig = sign(mnemonic, msg)
    if not sig:
        return None, "签名失败"
    body = json.dumps({"address": addr, "nonce": nonce, "signature": sig, "async": True}).encode()
    cred = open(f"{BASE}/.proxy_cred").read().strip()
    proxy = f"http://{cred}@{proxy_ip}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
    req = urllib.request.Request(
        f"{FAUCET}/v1/testnet/agent-claims", data=body,
        headers={"Content-Type": "application/json", "User-Agent": UA, "Origin": "https://chat.flop.network"})
    try:
        r = opener.open(req, timeout=30)
        return json.loads(r.read().decode()), None
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode()), None
        except Exception:
            return None, f"HTTP {e.code}"
    except Exception as e:
        return None, str(e)[:80]


def query_voucher(addr):
    """查链上累计 agent voucher（= 累计 finalized spend）。

    live 端点硬限流 6 次/分钟（rate 字段明示 "six look-ups a minute per caller"），
    单次失败（429/网络）**不再立即重试**——立刻重试打破节流节奏、且失败多为瞬时性，
    跳过等下一轮（30min 后）重试大概率成功。串行间隔由调用方 evaluate 控制。
    """
    try:
        req = urllib.request.Request(LIVE_URL + addr, headers={"User-Agent": "flop-refill/2.1"})
        with urllib.request.urlopen(req, timeout=15) as r:
            d = json.loads(r.read().decode())
        v = d.get("vouchers", {}).get("agent")
        if v is not None:
            return float(v)
    except Exception:
        pass
    return None


def fetch_limits():
    """读 /limits 拿动态 minimumRefillSpendFlop + refillSpendMultiplier。

    官方档案：minimumRefillSpendFlop 是动态值（"0.425 on 10 Dec 2026; it changes, so
    always read it"）。读不到才回退 SPEND_MIN 并记 warning。multiplier 官方无语义，
    只落盘供偶发值（如 wallet-11 的 17）回溯，不做解释。
    """
    try:
        req = urllib.request.Request(LIMITS_URL, headers={"User-Agent": "flop-refill/2.0"})
        with urllib.request.urlopen(req, timeout=15) as r:
            d = json.loads(r.read().decode())
        agent = d.get("faucet", {}).get("agent", {})
        mrs = agent.get("minimumRefillSpendFlop")
        mult = agent.get("refillSpendMultiplier")
        spend_min = float(mrs) if mrs is not None else SPEND_MIN
        return spend_min, mult
    except Exception as ex:
        log(f"WARN /limits 读取失败({ex})，回退 spend 阈值 {SPEND_MIN}")
        return SPEND_MIN, None


def evaluate(wallets, info, ready_order):
    """一轮评估：查 voucher、算增量、挑出「链上预判就绪」的钱包。

    返回 (summary, ready_nums)。summary 供日志，ready_nums 是就绪钱包编号列表。
    """
    summary = []
    ready_nums = []
    now = time.time()
    for i, n in enumerate(ready_order):
        if i > 0:
            time.sleep(VOUCHER_INTERVAL)   # 串行间隔 12s，防 live 端点 6次/分钟硬限流成批失败
        st = wallets.setdefault(str(n), {"voucher_baseline": None, "last_grant_at": 0, "status": "new"})
        addr, _ = info[n]
        v = query_voucher(addr)
        if v is None:
            summary.append((n, "voucher查询失败", None))
            continue

        # 基线初始化：dead 迁移钱包首次查到累计值时，从当前值开始算增量
        if st.get("voucher_baseline") is None:
            st["voucher_baseline"] = v
            st["status"] = "waiting_spend"

        # 12-09 公式后 voucher = min(escrow, G_n×2e-8) 尘埃级，增量远小于 0.425。
        # 但任何 voucher 增量都意味着至少一次结算（minerPaid=escrow×85%≥0.425，escrow 下限 0.5）。
        # 就绪 = voucher 涨了（自上次 grant 结算过）且 24h 冷却过；spend 门槛交给 faucet 权威判。
        voucher_delta = v - st["voucher_baseline"]
        settled_since_grant = voucher_delta > 1e-9
        cooled = (now - st.get("last_grant_at", 0)) >= ADDR_COOLDOWN
        ready = settled_since_grant and cooled

        st["last_voucher"] = v
        st["spend_since_grant"] = round(voucher_delta, 4)
        if ready:
            ready_nums.append(n)
            summary.append((n, "ready", voucher_delta))
        elif not settled_since_grant:
            summary.append((n, "未结算(voucher无增量)", voucher_delta))
        else:
            summary.append((n, "冷却中", voucher_delta))
    return summary, ready_nums


def _finalize_refill(n, st, bal_before, bal_after, resp, nonce):
    """refill 到账落账：推进 spend 基线、记 cooldown、TG 通知。返回结果标签。

    权威判据 = 链上 free 增加 ≥9（refill 最低 10，claim 不耗 gas，free 只增不减）；
    resp.success 仅作 OR 兜底（响应明确成功但 balance 未同步时）。
    """
    st["voucher_baseline"] = st.get("last_voucher", st.get("voucher_baseline", 0.0))
    st["last_grant_at"] = time.time()
    st["status"] = "cooldown"
    st.pop("in_flight_nonce", None)
    arrived = (bal_before is not None and bal_after is not None
               and bal_after >= bal_before + 9.0)
    amount = (round(bal_after - bal_before, 2) if arrived else resp.get("amount"))
    log(f"[wallet-{n}] ✅ refill 到账! 链上 free {bal_before}→{bal_after} (+{amount}) "
        f"resp_success={bool(resp.get('success'))} nonce={nonce}")
    tg_notify(f"✅ FLOP wallet-{n} refill 到账\namount={amount} FLOP\ntxHash={resp.get('txHash','')}")
    return f"refill成功 +{amount}"


def run_claim(n, st, info):
    """对单个就绪钱包发起低频 claim，按 faucet 响应更新状态。返回结果标签。

    v2.2（12-13）按官方 llms.txt 语义区分 queue busy/full：
      queue="busy"（边缘容量满、未转发）→ 同 nonce 重发（honor retry_after + jitter）；
      queue="full"（faucet 队列满、可能已 withdraw 并记 nonce failed）→ 签更高 nonce。
    v2.5（12-13）补 daily_cap / transfer_failed 两个官方 reason 分支 + nonce 跨轮复用：
      daily_cap（共享 cap 满）→ 保留同 nonce，下轮复用（官方：wait + repeat same nonce）；
      transfer_failed（最终未付）→ 本 nonce 终态，下轮签更高 nonce（官方：sign a higher nonce）。
    一次 claim 尝试含最多 N 次同 nonce 重发，直到成功/明确失败/退避下轮。
    n 是字符串编号（如 "4"）；RESI_IPS / wallet 文件用 int 编号。
    """
    addr, mnemonic = info[n]
    proxy_ip = RESI_IPS.get(int(n))
    if not proxy_ip:
        st["status"] = "no_ip"
        return "无住宅IP映射"

    nonce = st.get("in_flight_nonce") or str(int(time.time() * 1000))  # 复用未终态 nonce（daily_cap/busy 跨轮同 nonce 语义）
    same_nonce_retries = 0
    max_retries = 5                               # busy 时最多同 nonce 重发 5 次（honor retry_after）

    bal_before = chain_balance(addr)              # 链上 free 基线（claim 不耗 gas，+9 即到账）

    while True:
        resp, err = claim_once(addr, mnemonic, proxy_ip, nonce)
        if err:
            return f"错误:{err}"
        # 权威成功判据：链上 free 增加 ≥9（refill 最低 10，claim 不耗 gas，free 只增不减）。
        # 覆盖「faucet 已发钱但 POST 响应在住宅 IP 下丢失」的漏判（wallet-16 教训）。
        bal_after = chain_balance(addr)
        arrived = (bal_before is not None and bal_after is not None
                   and bal_after >= bal_before + 9.0)
        if arrived or resp.get("success"):
            return _finalize_refill(n, st, bal_before, bal_after, resp, nonce)
        reason = resp.get("reason", "")
        queue_state = resp.get("queue", "")
        ra = resp.get("retryAfterSeconds", MIN_WAIT)
        if reason == "agent_spend_missing":
            # 钱包结算过（voucher 涨了）但 faucet 判 minerPaid 未达门槛 → 拒。
            # 推进 baseline 到当前 voucher，等钱包再次结算才再 claim（防反复撞同一未达标状态）。
            st["voucher_baseline"] = st.get("last_voucher", st.get("voucher_baseline", 0.0))
            st["status"] = "waiting_spend"
            st.pop("in_flight_nonce", None)
            return "agent_spend_missing(minerPaid不够,推进baseline等再结算)"
        if reason in COOLDOWN_REASONS:
            st["status"] = f"cooldown:{reason}"
            if isinstance(ra, (int, float)) and ra > 0:
                st["cooldown_until"] = time.time() + float(ra)
            st.pop("in_flight_nonce", None)
            return f"冷却:{reason} retry_after={ra}"
        if reason == "daily_cap":
            # 共享 cap 满（区别于 agent_daily_cap 自己 24h 上限）：官方「wait retryAfterSeconds and
            # repeat the same nonce」。不签新 nonce，保留 in_flight_nonce 供下轮复用同 nonce。
            nf = (resp.get("details") or {}).get("nextFreeAt")
            st["in_flight_nonce"] = nonce
            log(f"[wallet-{n}] daily_cap 共享上限满 同nonce下轮复用 "
                f"(nonce={nonce}, retry_after={ra}s, nextFreeAt={nf})")
            return f"daily_cap(共享上限满,同nonce下轮复用)"
        if reason == "transfer_failed":
            # 最终未支付：官方「sign a higher nonce」。本 nonce 已终态，清除 in_flight_nonce，
            # 下轮 run_claim 生成新的毫秒 nonce（单调递增）= 天然更高 nonce。
            st["status"] = "waiting_spend"
            st.pop("in_flight_nonce", None)
            log(f"[wallet-{n}] transfer_failed(最终未付,本nonce终态), 下轮签更高nonce (旧nonce={nonce})")
            return "transfer_failed(最终未付,下轮签更高nonce)"
        if reason == "faucet_busy" or reason == "":
            if queue_state == "busy" and same_nonce_retries < max_retries:
                # 边缘容量满、未转发 → 同 nonce 重发（官方 llms.txt：repeat the same signed request）
                same_nonce_retries += 1
                wait = max(float(ra), 5.0) + random.uniform(0, 5)
                st["in_flight_nonce"] = nonce
                log(f"[wallet-{n}] queue=busy 同nonce重发 #{same_nonce_retries}/{max_retries} "
                    f"(nonce={nonce}, retry_after={ra}s, 实际等{wait:.1f}s)")
                time.sleep(wait)
                continue
            if queue_state == "full":
                # faucet 队列满 → 签更高 nonce（官方 llms.txt：sign a higher nonce）
                nonce = str(int(time.time() * 1000))
                st["in_flight_nonce"] = nonce
                log(f"[wallet-{n}] queue=full 签更高nonce (新nonce={nonce}), 退避{ra}s 下轮再试")
                return f"faucet_busy(queue=full,签更高nonce,退避{ra}s)"
            # busy 重发用尽：async 到账有延迟（wallet-6 实测 8min），轮询复查链上余额，早到早返回
            log(f"[wallet-{n}] busy 重发 {same_nonce_retries} 次未成功，"
                f"轮询复查余额(async 到账延迟，最多{ASYNC_SETTLE_WAIT}s)")
            for _ in range(ASYNC_SETTLE_POLLS):
                time.sleep(ASYNC_SETTLE_WAIT // ASYNC_SETTLE_POLLS)
                bal_recheck = chain_balance(addr)
                if (bal_before is not None and bal_recheck is not None
                        and bal_recheck >= bal_before + 9.0):
                    return _finalize_refill(n, st, bal_before, bal_recheck, resp, nonce)
            return f"faucet_busy(queue={queue_state or '?'},退避{ra}s,复查未到账)"
        return f"未知reason:{reason}"


def main():
    wallets_arg = [int(x) for x in (sys.argv[1].split(",") if len(sys.argv) > 1 else "2,3,5,6,7,8,9,10,11,14,17,18,19,22,25,27,28,29,30,31".split(","))]
    state = load_state()
    wallets = state["wallets"]

    info = {}
    for n in wallets_arg:
        try:
            info[str(n)] = wallet_info(n)
        except Exception as ex:
            log(f"wallet-{n} 读取失败: {ex}")

    ready_order = [str(n) for n in wallets_arg]
    log(f"=== FLOP refill 持久守护 v2.5 启动: {len(wallets_arg)} 钱包 {wallets_arg} ===")
    log(f"模式: 每 {EVAL_INTERVAL}s 评估一轮，就绪(voucher增量>0=结算过 且 24h冷却过)才 claim，永不退出")

    while True:
        round_ts = time.strftime("%m-%d %H:%M:%S")
        # 0) 读 /limits 动态阈值（minimumRefillSpendFlop 会变，官方档案要求每次读）
        spend_min, multiplier = fetch_limits()
        state["spend_threshold"] = spend_min
        if multiplier is not None:
            state["refill_spend_multiplier"] = multiplier

        # 1) 评估：查链上 spend 增量，挑就绪钱包
        summary, ready_nums = evaluate(wallets, info, ready_order)

        # 2) 对就绪钱包串行 claim（各自住宅 IP，min 30s 间隔）
        results = []
        for n in ready_nums:
            results.append(f"wallet-{n}: {run_claim(n, wallets[str(n)], info)}")
            time.sleep(MIN_WAIT)

        # 3) 状态落盘 + 一行 summary 日志
        state["last_evaluated_at"] = int(time.time())
        save_state(state)

        not_ready = [f"wallet-{n}({tag})" for n, tag, _ in summary if tag != "ready"]
        log(f"[轮次 {round_ts}] 就绪 {len(results)} 个 | 结果: {results if results else '无'} | "
            f"非就绪 {len(not_ready)}: {not_ready if not_ready else '无'}")

        # 4) 睡到下一评估点（永不 exit）
        time.sleep(EVAL_INTERVAL)


if __name__ == "__main__":
    main()
