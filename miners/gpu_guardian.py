#!/usr/bin/env python3
"""FLOP 矿工守护 bot — GPU 本地版（本地采集，无 SSH 隧道）。

与主服务器版 flop_miner_guardian.py 的告警语义一致，但采集层全部本地化：
- 60s 高频：docker ps / nvidia-smi / docker inspect env / docker logs diagnostics / RPC 断连签名
- 300s 慢采样：链上 fee（HTTP RPC state_getStorage）/ flopscan 校准+接单 / faucet stake

只读 + 告警，无自愈。判据阈值与原版一致。
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

BASE = "/opt/flop-guardian"
STATE_FILE = f"{BASE}/guardian_state.json"
LOG_FILE = f"{BASE}/guardian.log"

MINER_ADDR = "5H19bUqrgmX7TZ3m4zTet9UhxZAZMyEBVjBpB3PzjzmbkLFQ"
TG_CFG = os.path.expanduser("~/.config/dhorse/tg.txt")
TG_CHAT_ID = "<tg-chat-id-redacted>"

# —— 判据阈值（与主服务器版一致）——
SESSIONS_EXPECTED = 1            # A6000 14B KV cache 9.35GiB 仅 1.5x 并发，诚实档位 1
FEE_CEILING_EXPECTED = 1000      # SESSION_OFFER_MAX_FEE_MULTIPLIER 应为 1000
FEE_MULT_MATTEN = 95.0           # 链上 fee multiplier 摸顶
GPU_TEMP_MAX = 85                # GPU 温度上限（°C）
GPU_MEM_PCT_MAX = 95             # 显存占用率上限（%）
CONTAINER_FRAGS = ("worker", "backend", "tls")   # 关键容器名片段（gpu-prover/gpu-inventory 不计）

FAST_INTERVAL = 60
SLOW_INTERVAL = 300
ALERT_COOLDOWN = 1800

FLOPSCAN = f"https://testnet.flopscan.io/api/miners/{MINER_ADDR}"
FAUCET_LIMITS = "https://faucet.flop.network/limits"
RPC_URL = "https://testnet.flop.network"   # HTTP JSON-RPC（状态查询，不占 WSS 长连接）
# transactionPayment.NextFeeMultiplier 的 storage key（预计算，常量）
FEE_KEY = "0x3f1467a096bcd71a5b6a0c8155e208103f2edf3bdf381debe331ab7446addfdc"

WORKER_CONTAINER = "flop-miner-01-worker-1"


def log(msg):
    line = f"[{time.strftime('%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass


def sh(args, timeout=30):
    """本地子进程，返回 (stdout, rc)。失败返回 ("", -1) 不抛。"""
    try:
        r = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        return r.stdout, r.returncode
    except Exception:
        return "", -1


def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(s):
    tmp = STATE_FILE + ".tmp"
    try:
        with open(tmp, "w") as f:
            json.dump(s, f, ensure_ascii=False, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


def tg_notify(text):
    token = ""
    try:
        for line in open(TG_CFG):
            line = line.strip()
            if line.startswith("TOKEN="):
                token = line.split("=", 1)[1]
                break
    except Exception:
        pass
    if not token:
        return False
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        data = json.dumps({"chat_id": TG_CHAT_ID, "text": text}).encode()
        req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15)
        return True
    except Exception:
        return False


def http_json(url, timeout=20, retries=2):
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            last = e
            if i < retries:
                time.sleep(0.5 * (2 ** i))
    raise last


def edge_alert(state, key, condition, text_fn, fire_on_rise=True):
    a = state["alerts"].get(key, {"active": False, "last_fired": 0, "last_cleared": 0})
    now = time.time()
    if condition:
        if not a["active"]:
            a["active"] = True
        if fire_on_rise and now - a.get("last_fired", 0) >= ALERT_COOLDOWN:
            ok = tg_notify(text_fn())
            log(f"ALERT [{key}] {'已推送' if ok else 'TG 推送失败'}")
            if ok:
                a["last_fired"] = now
            # TG 失败不记 last_fired，下轮冷却到即补发（不再被冷却期吞掉）
    elif a["active"]:
        a["active"] = False
        a["last_cleared"] = now
    state["alerts"][key] = a


# —— 本地采集函数 ——

def collect_docker_ps():
    out, rc = sh(["docker", "ps", "--format", "{{.Names}}|{{.Status}}"])
    if rc != 0:
        return []
    return [l for l in out.splitlines() if "|" in l]


def collect_gpus():
    out, rc = sh(["nvidia-smi", "--query-gpu=name,memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw",
                  "--format=csv,noheader,nounits"])
    gpus = []
    if rc == 0:
        for line in out.splitlines():
            p = [x.strip() for x in line.split(",")]
            if len(p) >= 6:
                gpus.append({"name": p[0], "mem_used_mib": p[1], "mem_total_mib": p[2],
                             "util_pct": p[3], "temp_c": p[4], "power_w": p[5]})
    return gpus


def collect_worker_env():
    out, rc = sh(["docker", "inspect", WORKER_CONTAINER,
                  "--format", "{{range .Config.Env}}{{println .}}{{end}}"])
    env = {}
    if rc == 0:
        for line in out.splitlines():
            if "=" in line:
                k, _, v = line.partition("=")
                env[k] = v
    return env


def collect_diag():
    out, rc = sh(["docker", "logs", "--tail", "400", WORKER_CONTAINER])
    if rc != 0:
        return {}, []
    diag = {}
    logs_bad = []
    for line in reversed(out.splitlines()):
        if "standing offer diagnostics" in line:
            # 取 JSON 段（{ 到 }）
            i = line.find("{")
            j = line.rfind("}")
            if 0 <= i < j:
                try:
                    diag = json.loads(line[i:j + 1])
                except Exception:
                    pass
            break
    for line in out.splitlines()[-300:]:
        if "1006" in line or "WebSocket is not connected" in line or "disconnected from" in line:
            logs_bad.append(line.strip())
    return diag, logs_bad[-5:]


def collect_fee():
    """链上 fee multiplier（HTTP RPC state_getStorage + FixedU128 little-endian 解码）。"""
    try:
        body = json.dumps({"id": 1, "jsonrpc": "2.0", "method": "state_getStorage",
                           "params": [FEE_KEY]}).encode()
        req = urllib.request.Request(RPC_URL, data=body, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = json.loads(resp.read().decode()).get("result")
        if raw and raw.startswith("0x") and len(raw) >= 34:
            return int.from_bytes(bytes.fromhex(raw[2:]), "little") / 1e18
    except Exception:
        pass
    return None


def _num(x):
    try:
        return float(x)
    except Exception:
        return None


def containers_status(lines):
    out = {f: False for f in CONTAINER_FRAGS}
    for line in lines:
        if "|" not in line:
            continue
        name, status = line.split("|", 1)
        is_up = status.strip().startswith("Up")
        for f in CONTAINER_FRAGS:
            if f in name:
                out[f] = is_up
    return out


def fast_tick(state, fire):
    """60s：本地健康层。返回 (worker, diag, logs) 供慢采样复用。"""
    worker = {}
    diag = {}
    logs = []

    # —— 容器健康 ——
    cs = containers_status(collect_docker_ps())
    down = [f for f, up in cs.items() if not up]
    edge_alert(state, "container_down", bool(down),
               lambda: "🔴 FLOP 矿工容器异常\n\n非 Up 容器: " + ", ".join(down) +
                       "\n（worker/backend/tls 任一掉线都会影响接单/结算）", fire)

    # —— GPU ——
    gpus = collect_gpus()
    edge_alert(state, "gpu_absent", len(gpus) == 0,
               lambda: "🔴 FLOP GPU 掉卡\n\nnvidia-smi 未返回任何 GPU（可能驱动崩溃/卡掉线）。", fire)
    hot, oom = [], []
    for g in gpus:
        temp = _num(g.get("temp_c"))
        if temp is not None and temp > GPU_TEMP_MAX:
            hot.append(f"{g.get('name')}={temp}°C")
        used = _num(g.get("mem_used_mib"))
        total = _num(g.get("mem_total_mib"))
        if used is not None and total and total > 0 and (used / total) * 100 > GPU_MEM_PCT_MAX:
            oom.append(f"{g.get('name')}={used}/{total}MiB")
    edge_alert(state, "gpu_hot", bool(hot),
               lambda: "🌡️ FLOP GPU 温度过高\n\n" + "\n".join(hot), fire)
    edge_alert(state, "gpu_oom", bool(oom),
               lambda: "🧠 FLOP GPU 显存接近耗尽\n\n" + "\n".join(oom), fire)

    # —— worker env 参数漂移 ——
    env = collect_worker_env()
    worker["version"] = env.get("FLOP_IMAGE_VERSION", "").split(":")[-1] or env.get("FLOP_IMAGE_VERSION", "")
    sessions = env.get("MINER_MAX_CONCURRENT_SESSIONS")
    try:
        worker["concurrent_sessions"] = int(sessions) if sessions else None
    except Exception:
        worker["concurrent_sessions"] = None
    try:
        worker["fee_ceiling"] = int(env.get("SESSION_OFFER_MAX_FEE_MULTIPLIER", 0))
    except Exception:
        worker["fee_ceiling"] = None
    worker["escrow_floor"] = env.get("SESSION_OFFER_MIN_ESCROW_FLOP", "")
    worker["model_name"] = env.get("MINER_MODEL", "") or env.get("OPENROUTER_MODEL_SLUG", "")
    worker["model_hash"] = env.get("MODEL_HASH", "")

    edge_alert(state, "sessions_drift",
               worker["concurrent_sessions"] is not None and worker["concurrent_sessions"] != SESSIONS_EXPECTED,
               lambda: f"⚙️ FLOP 并发档位漂移\n\nMINER_MAX_CONCURRENT_SESSIONS={worker['concurrent_sessions']}，"
                       f"14B-BF16 应为 {SESSIONS_EXPECTED}。\n（re-enrol 后校准时一并改，bot 不自动改）", fire)

    fee_ceiling = worker["fee_ceiling"]
    edge_alert(state, "fee_ceiling_drift",
               fee_ceiling is None or (isinstance(fee_ceiling, int) and fee_ceiling < FEE_CEILING_EXPECTED),
               lambda: f"⚙️ FLOP fee ceiling 漂移\n\nSESSION_OFFER_MAX_FEE_MULTIPLIER={fee_ceiling}，"
                       f"应为 {FEE_CEILING_EXPECTED}。\n低于当前链上 fee 时报价签不出（feeBlocked）被踢出池。", fire)

    escrow_floor = worker["escrow_floor"]
    edge_alert(state, "escrow_floor_drift",
               escrow_floor is not None and str(escrow_floor).strip() != "",
               lambda: f"⚙️ FLOP escrow floor 被误设\n\nSESSION_OFFER_MIN_ESCROW_FLOP={escrow_floor}，"
                       f"应保持未设。\n设了会挡掉高 gn 好单（有害）。", fire)

    # —— diagnostics ——
    diag, logs = collect_diag()
    fee_blocked = int(diag.get("feeBlocked") or 0)
    edge_alert(state, "fee_blocked_active", fee_blocked > 0,
               lambda: f"⚠️ FLOP feeBlocked 增长（{fee_blocked}）\n\n"
                       f"链上 fee 超过 offer ceiling，报价签不出，会被踢出池。\n等 fee 回落，禁重启。", fire)

    prev_t = int((state.get("last_diag") or {}).get("timeouts") or 0)
    cur_t = int(diag.get("timeouts") or 0)
    edge_alert(state, "timeout_surge", cur_t > 0 and cur_t > prev_t,
               lambda: f"⚠️ FLOP 会话超时增长（{prev_t} → {cur_t}）\n\n"
                       f"推理 60s / 结算重放 120s 硬超时白跑。见 worker 日志定位阶段。", fire)

    state["last_diag"] = {
        "feeBlocked": int(diag.get("feeBlocked") or 0),
        "timeouts": int(diag.get("timeouts") or 0),
        "signed": int(diag.get("signed") or 0),
        "accepted": int(diag.get("accepted") or 0),
        "consumed": int(diag.get("consumed") or 0),
        "scheduled": int(diag.get("scheduled") or 0),
    }

    return worker, diag, logs


def slow_tick(state, fire, diag, logs):
    """300s：链上 fee / flopscan 校准 phase + 接单 / faucet 赞助 stake。"""
    # —— 链上 fee 摸顶 ——
    fee_mult = collect_fee()
    if fee_mult is not None:
        state["last_fee_mult"] = fee_mult
        edge_alert(state, "fee_matten", fee_mult > FEE_MULT_MATTEN,
                   lambda: f"📉 链上 fee 摸顶（{fee_mult:.1f}x > {FEE_MULT_MATTEN}x）\n\n"
                           f"需求端 agent 停摆，矿工跟着没单。等回落到 ~35x 以下恢复。", fire)
    else:
        log("链上 fee 查询失败（公共 RPC 拥堵），跳过 fee 判据")

    # —— flopscan 校准 phase ——
    phase = state.get("last_phase")
    try:
        m = http_json(FLOPSCAN, timeout=30)
        if isinstance(m, dict) and "error" not in m and "not_found" not in m:
            cal = m.get("calibration") or {}
            phase = cal.get("phase")
            if phase in ("Invalidated", "Active", "Calibrating", "Accepted"):
                prev_phase = state.get("last_phase")
                state["last_phase"] = phase
                if prev_phase is not None and phase == "Invalidated" and prev_phase != "Invalidated":
                    edge_alert(state, "calib_invalidated", True,
                               lambda: "🔴 FLOP 矿工校准 Invalidated（空转烧钱）\n\n"
                                       "cap 作废、A100 空转 ~$30/天，等 issue #3964 re-enrol。", fire)
                elif phase != "Invalidated":
                    edge_alert(state, "calib_invalidated", False, lambda: "", fire)
                rpc_err = any("1006" in (l or "") or "WebSocket is not connected" in (l or "")
                              for l in logs)
                d = diag or {}
                rpc_stuck = (phase == "Active" and int(d.get("signed") or 0) == 0
                             and int(d.get("accepted") or 0) == 0
                             and int(d.get("feeBlocked") or 0) == 0 and rpc_err)
                edge_alert(state, "rpc_stuck", rpc_stuck,
                           lambda: "🔌 FLOP worker RPC 断连（Active 但 signed=0）\n\n"
                                   "日志见 1006/WebSocket not connected。\n"
                                   "限流期禁盲重启：先 docker exec 容器内直测 wss，测通才走 wrapper 重建。", fire)

            work = m.get("work") or {}
            state["last_settled"] = int(work.get("settled") or 0)
            state["last_in_flight"] = int(work.get("inFlight") or 0)
        else:
            log(f"flopscan 返回异常: {str(m)[:80]}")
    except Exception as e:
        log(f"flopscan 拉取失败: {e}")

    # —— faucet 赞助 stake ——
    try:
        limits = http_json(FAUCET_LIMITS, timeout=20)
        sm = limits.get("sponsor", {}).get("miner", {})
        auto = sm.get("automatic", {})
        cap = sm.get("capacity", {})
        state["sponsor_stake"] = {
            "status": sm.get("status"),
            "remaining_flop": (auto.get("stakeAtRisk") or {}).get("remainingFlop"),
            "unbonding": cap.get("unbonding"),
            "capacity_used": cap.get("used"),
            "capacity_max": cap.get("max"),
        }
    except Exception as e:
        log(f"faucet limits 拉取失败: {e}")

    # —— 空转烧钱判别（三条件同成立）——
    idle = (state.get("last_phase") == "Invalidated"
            and (state.get("last_fee_mult") or 0) > FEE_MULT_MATTEN
            and int((state.get("last_diag") or {}).get("signed") or 0) == 0)
    edge_alert(state, "idle_burning", idle,
               lambda: "🔥 FLOP 矿工空转烧钱确认\n\n"
                       "Invalidated（无 cap）+ fee 摸顶 + signed=0 三条件同成立。\n"
                       "A100 $1.28/h ≈ $30/天，唯一解 = issue #3964 re-enrol 后重新校准。", fire)


def startup_summary(state, worker, diag):
    lines = ["🤖 FLOP 矿工守护 bot 已上线（GPU 本地版，只读巡检 + 告警，无自愈）", ""]
    lines.append(f"矿工: {MINER_ADDR[:16]}...")
    lines.append(f"worker 版本: {worker.get('version') or '?'}")
    lines.append(f"并发档位: {worker.get('concurrent_sessions')}（14B@48GB 应 1）")
    lines.append(f"fee ceiling: {worker.get('fee_ceiling')}（应 1000）")
    lines.append(f"escrow floor: {'已设 ' + str(worker.get('escrow_floor')) if (worker.get('escrow_floor') and str(worker.get('escrow_floor')).strip()) else '未设（正确）'}")
    d = diag or {}
    lines.append(f"diagnostics: scheduled={d.get('scheduled')} signed={d.get('signed')} "
                 f"accepted={d.get('accepted')} consumed={d.get('consumed')} "
                 f"feeBlocked={d.get('feeBlocked')} timeouts={d.get('timeouts')}")
    lines.append(f"校准 phase: {state.get('last_phase') or '待采集'}")
    lines.append(f"链上 fee: {state.get('last_fee_mult', '待采集')}")
    lines.append("")
    lines.append("本地采集（无 SSH 隧道）；60s 健康 + 300s 慢采样；边沿触发 TG，30min 冷却。")
    ok = tg_notify("\n".join(lines))
    log(f"startup summary {'已推送' if ok else 'TG 推送失败'}")


def main():
    os.makedirs(BASE, exist_ok=True)
    first_run = not os.path.exists(STATE_FILE)
    state = load_state()
    state.setdefault("alerts", {})
    state.setdefault("started_at", time.time())
    log(f"=== flop-miner-guardian GPU 本地版 启动（first_run={first_run}，60s 高频 + 300s 慢采样，无自愈）===")

    last_slow = 0.0
    worker, diag, logs = fast_tick(state, fire=False)
    slow_tick(state, fire=False, diag=diag, logs=logs)
    save_state(state)
    if first_run:
        startup_summary(state, worker, diag)
    last_slow = time.time()

    while True:
        now = time.time()
        worker, diag, logs = fast_tick(state, fire=True)
        if now - last_slow >= SLOW_INTERVAL:
            slow_tick(state, fire=True, diag=diag, logs=logs)
            last_slow = now
            log("slow tick: phase=%s fee=%.1f sessions=%s signed=%s feeblocked=%s timeouts=%s" % (
                state.get("last_phase"),
                state.get("last_fee_mult") or 0.0,
                worker.get("concurrent_sessions") if worker else "?",
                (diag or {}).get("signed"),
                (diag or {}).get("feeBlocked"),
                (diag or {}).get("timeouts"),
            ))
        save_state(state)
        time.sleep(FAST_INTERVAL)


if __name__ == "__main__":
    main()
