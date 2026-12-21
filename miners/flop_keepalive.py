#!/usr/bin/env python3
"""FLOP 矿工整机探活 — 主服务器轻量 keepalive。

只做一件 GPU 本地 guardian 覆盖不到的事：GPU 整机失联检测。
矿工内部状态（容器/GPU/env/diagnostics/fee/flopscan/faucet）已由 GPU 本地版
gpu_guardian.py 负责，本脚本不重复采集，仅轻量 SSH echo 探活 + flopscan 链上交叉验证。

告警：连续 3 次 SSH 失败 → 失联；恢复 → 恢复。flopscan settled 停更 ≥ 阈值且
phase=Invalidated 时作为失联的链上佐证（交叉验证，防 SSH 隧道单独断时误报）。
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, "/root/flop-monitor")
import collect  # 复用 tg_notify + PRIMARY_ADDR

BASE = "/root/flop-monitor"
STATE_FILE = f"{BASE}/keepalive_state.json"
LOG_FILE = f"{BASE}/keepalive.log"

INTERVAL = 120            # 探活间隔
FAIL_THRESHOLD = 3        # 连续失败 N 次才告警（防抖动）
FLOPSCAN = f"https://testnet.flopscan.io/api/miners/{collect.PRIMARY_ADDR}"
SETTLED_STALL_HOURS = 12  # settled 停更时长阈值（小时）

SSH_ECHO = [
    "ssh", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
    "-o", "ConnectTimeout=10", "-o", "BatchMode=yes",
    "-i", "/root/.ssh/id_ed25519", "-p", "<ssh-port-redacted>", "root@<frp-host-redacted>", "echo ok",
]


def log(msg):
    line = f"[{time.strftime('%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG_FILE, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load_state():
    try:
        return json.load(open(STATE_FILE))
    except Exception:
        return {}


def save_state(s):
    tmp = STATE_FILE + ".tmp"
    try:
        json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=2)
        os.replace(tmp, STATE_FILE)
    except Exception:
        pass


def ssh_echo_ok():
    try:
        r = subprocess.run(SSH_ECHO, capture_output=True, text=True, timeout=15)
        return r.returncode == 0
    except Exception:
        return False


def flopscan_snapshot():
    """返回 (settled, phase) 或 (None, None)。"""
    try:
        req = urllib.request.Request(FLOPSCAN, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=20) as resp:
            m = json.loads(resp.read().decode())
        if isinstance(m, dict) and "error" not in m and "not_found" not in m:
            work = m.get("work") or {}
            cal = m.get("calibration") or {}
            return int(work.get("settled") or 0), cal.get("phase")
    except Exception:
        pass
    return None, None


def main():
    state = load_state()
    state.setdefault("consec_fail", 0)
    state.setdefault("down_alerted", False)
    state.setdefault("last_settled_ts", 0)
    state.setdefault("started_at", time.time())
    log("=== flop keepalive 启动（120s SSH echo 探活 + flopscan 交叉验证）===")

    # 建基线：先记一次 settled 快照时间戳
    settled, phase = flopscan_snapshot()
    if settled is not None:
        state["last_settled"] = settled
        state["last_settled_ts"] = time.time()

    while True:
        ok = ssh_echo_ok()

        if not ok:
            state["consec_fail"] += 1
            if state["consec_fail"] >= FAIL_THRESHOLD and not state["down_alerted"]:
                settled, phase = flopscan_snapshot()
                stall = ""
                if phase == "Invalidated":
                    stall = "\n链上 phase=Invalidated（校准作废中，与失联无关）。"
                elif settled is not None and state.get("last_settled_ts"):
                    if time.time() - state["last_settled_ts"] > SETTLED_STALL_HOURS * 3600:
                        stall = f"\n链上 settled 已停更 {SETTLED_STALL_HOURS}h+，疑似整机失联（非仅隧道断）。"
                ok2 = collect.tg_notify(
                    "🚨 FLOP 矿工整机疑似失联\n\n"
                    f"SSH echo 连续 {state['consec_fail']} 次失败（frp 隧道或 GPU 机器异常）。\n"
                    f"当前链上 settled={settled} phase={phase}。" + stall +
                    "\n\n先查 GPU VM 状态（GPU.ai 控制台 / 计费）；"
                    "若链上 settled 正常增长则只是隧道断、矿工没事。")
                log(f"失联告警 {'已推送' if ok2 else 'TG 推送失败'}（consec_fail={state['consec_fail']}）")
                state["down_alerted"] = True
        else:
            if state["down_alerted"]:
                collect.tg_notify("✅ FLOP 矿工整机已恢复（SSH echo 重新可达）")
                log("恢复告警已推送")
            state["consec_fail"] = 0
            state["down_alerted"] = False
            # 每轮成功时刷新 settled 快照
            settled, phase = flopscan_snapshot()
            if settled is not None and settled != state.get("last_settled"):
                state["last_settled"] = settled
                state["last_settled_ts"] = time.time()

        save_state(state)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
