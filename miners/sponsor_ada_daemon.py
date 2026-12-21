#!/usr/bin/env python3
"""FLOP Ada 新矿工 sponsor 抢窗口 daemon（盯 sponsor.miner.status，open 即抢）。

主服务器跑，SSH 到 Ada（frp :<ssh-port-redacted>）执行 sponsor.sh。
- 每 60s 查 /limits 的 sponsor.miner.status
- status==open 才 ssh 跑 sponsor.sh（非 open 不无谓打）
- sponsor.sh 返回 200/201=成功（TG 通知+退出）；409=已赞助（TG+退出）
- 429/503/其它=honor retryAfterSeconds（从输出解析，回退 60s）
- 连续 sponsor_unavailable 只记录不循环重试
"""
import json
import subprocess
import time
import urllib.request

LIMITS_URL = "https://faucet.flop.network/limits"
MINER_ADDR = "5FEyqA9absfF6WAvAgn6qv6LWqMq7RVwiLnMW3YzxQoLPmPx"
SSH = ["ssh", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
       "-o", "ConnectTimeout=20", "-i", "/root/.ssh/id_ed25519", "-p", "<ssh-port-redacted>",
       "root@<frp-host-redacted>"]
TG_CFG = "/root/.config/dhorse/tg.txt"
TG_CHAT_ID = "<tg-chat-id-redacted>"
STATE_FILE = "/root/flop-monitor/sponsor_ada_state.json"
POLL = 60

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

def http_json(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())

def load_state():
    try:
        with open(STATE_FILE) as f:
            return json.load(f)
    except Exception:
        return {}

def save_state(s):
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(s, f, ensure_ascii=False, indent=2)
    except Exception:
        pass

def run_sponsor():
    """SSH 到 Ada 跑 sponsor.sh，返回 (stdout, rc)。"""
    cmd = SSH + ["cd /opt/flop-miner && export FLOP_NETWORK=testnet FLOP_RPC=wss://testnet.flop.network SPONSOR_ROLE=miner FLOP_MINER_READINESS='gpu-probe-v1|0.1.745|1' && timeout 120 ./sponsor.sh 2>&1"]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        return (r.stdout or "") + (r.stderr or ""), r.returncode
    except Exception as e:
        return f"ssh 异常: {e}", -1

def parse_retry(out):
    """从 sponsor.sh 输出解析 retryAfterSeconds，回退 60。"""
    try:
        for line in out.splitlines():
            if "retryAfterSeconds" in line:
                v = line.split("retryAfterSeconds")[-1].strip(" :}")
                return max(10, int(float(v)))
    except Exception:
        pass
    return 60

def main():
    state = load_state()
    state.setdefault("started_at", time.time())
    state.setdefault("attempts", 0)
    log = lambda m: print(f"[{time.strftime('%m-%d %H:%M:%S')}] {m}", flush=True)

    log(f"=== Ada sponsor daemon 启动，盯 {MINER_ADDR[:16]}... ===")
    log(f"首次查询 /limits ...")
    last_status = None
    last_report = {}

    while True:
        try:
            limits = http_json(LIMITS_URL)
            sm = limits.get("sponsor", {}).get("miner", {})
            status = sm.get("status")
            reason = sm.get("reason")
            held = limits.get("signingHeld")

            # 状态变化才记录
            if status != last_status:
                log(f"sponsor.status: {last_status} -> {status} (reason={reason}, signingHeld={held})")
                last_status = status

            state["status"] = status
            state["reason"] = reason
            state["signingHeld"] = held
            state["last_check"] = time.time()

            # 只有 open 才 sponsor（避免 sponsor_unavailable 时无谓打）
            if status == "open":
                log("窗口 open，跑 sponsor.sh ...")
                out, rc = run_sponsor()
                state["attempts"] += 1
                log(f"sponsor.sh rc={rc}")
                log(out[-500:] if out else "(无输出)")

                if rc == 0 and ("200" in out or "201" in out or "already sponsored" in out or "409" in out):
                    msg = "✅ FLOP Ada 新矿工赞助成功\n\n"
                    msg += f"账户: {MINER_ADDR}\n"
                    msg += f"sponsor.sh 返回: {out[-300:]}"
                    tg_notify(msg)
                    log("赞助成功，daemon 退出")
                    state["done"] = True
                    save_state(state)
                    break

                retry = parse_retry(out)
                log(f"sponsor 未成（rc={rc}），honor retryAfterSeconds={retry}s")
                save_state(state)
                time.sleep(retry)
                continue

            # 非 open：记录状态，不 sponsor
            save_state(state)

        except Exception as e:
            log(f"查询异常: {e}")

        time.sleep(POLL)

if __name__ == "__main__":
    main()
