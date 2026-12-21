#!/usr/bin/env python3
"""FLOP testnet 矿工状态采集脚本（多矿工版）。

数据源（全只读）：
  1. SSH 到每台 GPU host：self-check.sh --json + nvidia-smi + docker ps + worker diagnostics
  2. flopscan explorer API：/api/miners/{addr}（校准 + 接单 + 收益）
  3. 链上 balance/nonce/fee（本机 @polkadot 直连，按地址查）
  4. GitHub API：issue #3964（A6000 主账户 re-enrol 审批状态）
  5. faucet limits：sponsor.miner.status（自动赞助开门信号）

输出 web/status.json，前端 index.html 轮询。无第三方依赖，标准库即可。
"""
import json
import os
import subprocess
import sys
import time
import urllib.request

# 矿工清单：A6000（14B，主账户）+ Ada（32B-FP8，新账户）
MINERS = [
    {
        "name": "A6000-14B",
        "addr": "5H19bUqrgmX7TZ3m4zTet9UhxZAZMyEBVjBpB3PzjzmbkLFQ",
        "ssh_port": "<ssh-port-redacted>",
        "model": "Qwen3-14B",
    },
    {
        "name": "Ada-32B",
        "addr": "5FEyqA9absfF6WAvAgn6qv6LWqMq7RVwiLnMW3YzxQoLPmPx",
        "ssh_port": "<ssh-port-redacted>",
        "model": "Qwen3-32B-FP8",
    },
]
# 主账户（issue / 校准恢复 / 首单 TG 推送针对它；#3964 是它的 re-enrol）
PRIMARY_ADDR = MINERS[0]["addr"]

ISSUE_NUM = "3964"
ISSUE_REPO = "flop-labs/network"
GITHUB_OWN_ACCOUNT = "iris870"
WEB_DIR = "/var/www/flop-monitor/web"
ISSUE_STATE_FILE = "/root/flop-monitor/issue_3964_state.json"
FIRST_JOB_STATE_FILE = "/root/flop-monitor/first_job_state.json"
CALIB_STATE_FILE = "/root/flop-monitor/calibration_state.json"
# 主账户换模型触发 DeclaredGpuInventoryChanged 的 invalidate 块；新校准 accepted 必在此块之后
CALIB_INVALIDATED_BLOCK = 1545495
TG_CFG = os.path.expanduser("~/.config/dhorse/tg.txt")
TG_CHAT_ID = "<tg-chat-id-redacted>"

REMOTE = (
    "cd /opt/flop-miner && "
    "echo '===SELFCHECK==='; "
    "sudo ./self-check.sh --json 2>/dev/null; "
    "echo '===GPU==='; "
    "nvidia-smi --query-gpu=name,memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw "
    "--format=csv,noheader,nounits 2>/dev/null; "
    "echo '===DOCKER==='; "
    "docker ps --format '{{.Names}}|{{.Status}}' 2>/dev/null; "
    "echo '===WORKER==='; "
    "docker inspect flop-miner-01-worker-1 --format '{{.Config.Image}}' 2>/dev/null; "
    "docker inspect flop-miner-01-worker-1 --format '{{range .Config.Env}}{{println .}}{{end}}' 2>/dev/null "
    "| grep -E 'MINER_MAX_CONCURRENT_SESSIONS|FLOP_IMAGE_VERSION|MODEL_NAME|SESSION_OFFER_MAX_FEE_MULTIPLIER|SESSION_OFFER_MIN_ESCROW_FLOP'; "
    "docker logs --tail 400 flop-miner-01-worker-1 2>&1 | grep 'standing offer diagnostics' | tail -1; "
    "echo '===LOGS==='; "
    "docker logs --tail 300 flop-miner-01-worker-1 2>&1 | grep -E '1006|WebSocket is not connected|disconnected from' | tail -5; "
    "echo '===NODE==='; "
    "docker exec flop-miner-01-worker-1 node -e "
    "'fetch(\\\"http://flop-node:9944\\\",{method:\\\"POST\\\",headers:{\\\"Content-Type\\\":\\\"application/json\\\"},"
    "body:JSON.stringify({id:1,jsonrpc:\\\"2.0\\\",method:\\\"system_syncState\\\",params:[]})})"
    ".then(r=>r.json()).then(j=>console.log(JSON.stringify(j.result)))"
    ".catch(e=>console.log(\\\"ERR:\\\"+e.message))' 2>/dev/null"
    "; exit 0"
)


def http_json(url, timeout=20, retries=0, backoff=0.5,
              retry_codes=(429, 500, 502, 503, 504)):
    """GET JSON。UA 用 Mozilla/5.0（flopscan 对自定义 UA 歧视性返回 503）。"""
    last_err = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in retry_codes and i < retries:
                last_err = e
                time.sleep(backoff * (2 ** i))
                continue
            raise
        except Exception as e:
            last_err = e
            if i < retries:
                time.sleep(backoff * (2 ** i))
            else:
                raise
    raise last_err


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


def load_json(path):
    try:
        return json.load(open(path))
    except Exception:
        return None


def save_json(cur, path):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(cur, f, ensure_ascii=False)
    os.replace(tmp, path)


def check_issue_change(prev, cur):
    changes = []
    if prev.get("state") != cur.get("state"):
        changes.append(f"state: {prev.get('state')} → {cur.get('state')}")
    if prev.get("state_reason") != cur.get("state_reason"):
        changes.append(f"state_reason: {prev.get('state_reason')} → {cur.get('state_reason')}")
    if prev.get("others_comments") != cur.get("others_comments"):
        changes.append(f"新评论（非本账号）: {prev.get('others_comments')} → {cur.get('others_comments')}")
    if sorted(prev.get("labels") or []) != sorted(cur.get("labels") or []):
        changes.append(f"labels: {prev.get('labels')} → {cur.get('labels')}")
    return changes


def first_job_signal(prev, cur):
    events = []
    prev_settled = int(prev.get("settled") or 0)
    cur_settled = int(cur.get("settled") or 0)
    prev_kind = prev.get("kind") or "none"
    cur_kind = cur.get("kind") or "none"
    if prev_settled == 0 and cur_settled > 0:
        events.append(f"work.settled: 0 → {cur_settled}（首单接单）")
    if prev_kind != "paid" and cur_kind == "paid":
        events.append(f"lastJob.kind: {prev_kind} → paid（首单付费结算）")
    return events


def ssh_remote(port):
    ssh = [
        "ssh", "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null",
        "-o", "ConnectTimeout=15", "-i", "/root/.ssh/id_ed25519",
        "-p", port, "root@<frp-host-redacted>",
    ]
    try:
        r = subprocess.run(ssh + [REMOTE], capture_output=True, text=True, timeout=240)
        return r.stdout, r.returncode
    except Exception as e:
        return "", f"ssh failed: {e}"


def parse_remote(out):
    sections = {"selfcheck": [], "gpu": [], "docker": [], "worker": [], "logs": [], "node": []}
    cur = None
    for line in out.splitlines():
        if line == "===SELFCHECK===":
            cur = "selfcheck"
        elif line == "===GPU===":
            cur = "gpu"
        elif line == "===DOCKER===":
            cur = "docker"
        elif line == "===WORKER===":
            cur = "worker"
        elif line == "===LOGS===":
            cur = "logs"
        elif line == "===NODE===":
            cur = "node"
        elif cur:
            sections[cur].append(line)
    return sections


def parse_worker(sec_worker):
    worker = {"version": None, "concurrent_sessions": None, "model": None, "diag": None,
              "fee_ceiling": None, "escrow_floor": None}
    for line in sec_worker:
        s = line.strip()
        if not s:
            continue
        if "ghcr.io" in s and "miner-worker" in s:
            import re as _re
            m = _re.search(r":(v[0-9.]+)@", s)
            if m:
                worker["version"] = m.group(1)
        elif s.startswith("MINER_MAX_CONCURRENT_SESSIONS="):
            try:
                worker["concurrent_sessions"] = int(s.split("=", 1)[1])
            except Exception:
                pass
        elif s.startswith("SESSION_OFFER_MAX_FEE_MULTIPLIER="):
            try:
                worker["fee_ceiling"] = int(s.split("=", 1)[1])
            except Exception:
                worker["fee_ceiling"] = s.split("=", 1)[1]
        elif s.startswith("SESSION_OFFER_MIN_ESCROW_FLOP="):
            worker["escrow_floor"] = s.split("=", 1)[1]
        elif s.startswith("FLOP_IMAGE_VERSION="):
            if not worker["version"]:
                worker["version"] = s.split("=", 1)[1].strip()
        elif s.startswith("MODEL_NAME="):
            worker["model"] = s.split("=", 1)[1].strip()
        elif "standing offer diagnostics" in s:
            import re as _re
            m = _re.search(r"standing offer diagnostics (\{.*\})", s)
            if m:
                try:
                    worker["diag"] = json.loads(m.group(1))
                except Exception:
                    pass
    return worker


def fetch_chain(addr):
    """本机 @polkadot 直连查链上 balance/nonce/fee/block（按地址）。"""
    node_bin = "/root/.nvm/versions/node/v22.22.2/bin/node"
    node_path = "/root/.local/share/flop-cli/0.11.1/node_modules"
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "chain_probe.cjs")
    try:
        env = dict(os.environ)
        env["NODE_PATH"] = node_path
        r = subprocess.run([node_bin, script, addr], capture_output=True, text=True,
                           timeout=60, env=env)
        for line in r.stdout.splitlines():
            line = line.strip()
            if line.startswith("{"):
                d = json.loads(line)
                if "nonce" in d:
                    return d
        return {"error": r.stdout.strip()[:80] or r.stderr.strip()[:80]}
    except Exception as e:
        return {"error": str(e)[:80]}


def gn_accum_file(addr):
    return f"/root/flop-monitor/gn_accum_{addr[:12]}.json"


def accumulate_gn(sessions, acc):
    seen = acc.get("seen", {})
    now_ms = int(time.time() * 1000)
    recent_24h = 0
    total = acc.get("total_gn", 0)
    for x in sessions or []:
        if x.get("status") != "settled" or x.get("paymentStatus") != "PAID":
            continue
        cid = x.get("channelId")
        gn = int(x.get("aggregateGn") or 0)
        ts = x.get("updatedAt") or x.get("settlement", {}).get("timestamp")
        if cid and cid not in seen:
            seen[cid] = gn
            total += gn
        try:
            t = int(ts)
        except Exception:
            t = int(x.get("openedAt") or 0)
        if t and (now_ms - t) <= 86400000:
            recent_24h += gn
    acc["seen"] = seen
    acc["total_gn"] = total
    return total, recent_24h


def collect_onchain(addr):
    """flopscan 按地址直查，返回 (onchain, prev_stale_safe)。"""
    try:
        m = http_json(f"https://testnet.flopscan.io/api/miners/{addr}", timeout=30,
                      retries=3, backoff=0.5)
        if "error" in m:
            return {"error": m["error"]}
        return m
    except urllib.error.HTTPError as e:
        return {"not_found": True} if e.code == 404 else {"error": str(e)}
    except Exception as e:
        return {"error": str(e)}


def collect_miner(m):
    d = {
        "name": m["name"],
        "addr": m["addr"],
        "model": m["model"],
        "ssh_ok": False,
        "worker": {},
        "chain": {},
        "selfcheck": [],
        "gpus": [],
        "containers": [],
        "flop_node_sync": {},
        "onchain": {},
        "runtime": {},
    }

    # 1. SSH 远端
    out, rc = ssh_remote(m["ssh_port"])
    sec = parse_remote(out)
    d["ssh_ok"] = rc == 0
    d["worker"] = parse_worker(sec["worker"])
    d["chain"] = fetch_chain(m["addr"])

    sc = []
    if sec["selfcheck"]:
        try:
            sc = json.loads("\n".join(sec["selfcheck"]))
        except Exception:
            sc = []
    d["selfcheck"] = sc

    gpus = []
    for line in sec["gpu"]:
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 6:
            gpus.append({
                "name": parts[0], "mem_used_mib": parts[1], "mem_total_mib": parts[2],
                "util_pct": parts[3], "temp_c": parts[4], "power_w": parts[5],
            })
    d["gpus"] = gpus

    containers = []
    for line in sec["docker"]:
        if "|" in line:
            name, state = line.split("|", 1)
            containers.append({"name": name, "status": state})
    d["containers"] = containers

    node = {}
    if sec["node"]:
        try:
            node = json.loads("".join(sec["node"]))
        except Exception:
            node = {}
    d["flop_node_sync"] = node

    # 2. flopscan onchain + runtime
    oc = collect_onchain(m["addr"])
    prev = load_json(f"{WEB_DIR}/status.json")
    prev_miner = None
    if isinstance(prev, dict):
        for pm in (prev.get("miners") or []):
            if pm.get("addr") == m["addr"]:
                prev_miner = pm
                break
    prev_onchain = (prev_miner or {}).get("onchain")
    # 瞬时故障兜底：flopscan 拉取失败且上次有健康数据 → 复用上次并标 stale
    if (isinstance(prev_onchain, dict)
            and "error" not in prev_onchain and "not_found" not in prev_onchain
            and ("error" in oc or "not_found" in oc)):
        prev_onchain = dict(prev_onchain)
        prev_onchain["stale"] = True
        oc = prev_onchain
    d["onchain"] = oc

    runtime = {
        "total_gn": 0, "recent_24h_gn": 0, "settled": 0, "buyers": 0,
        "sessions_total": 0, "success_rate": None, "latest_tx": None,
    }
    if isinstance(oc, dict) and "error" not in oc and "not_found" not in oc:
        work = oc.get("work") or {}
        sessions = work.get("recentSessions") or []
        acc = load_json(gn_accum_file(m["addr"])) or {"seen": {}, "total_gn": 0}
        total_gn, recent_24h = accumulate_gn(sessions, acc)
        save_json(acc, gn_accum_file(m["addr"]))
        agents = {x.get("agent") for x in sessions if x.get("agent")}
        settled_n = sum(1 for x in sessions if x.get("status") == "settled")
        total_n = len(sessions)
        runtime.update({
            "total_gn": total_gn,
            "recent_24h_gn": recent_24h,
            "settled": settled_n,
            "buyers": len(agents),
            "sessions_total": total_n,
            "success_rate": round(settled_n / total_n, 3) if total_n else None,
        })
        if sessions:
            latest = sessions[0]
            runtime["latest_tx"] = (latest.get("channelId") or "")[:18]
            runtime["latest_status"] = latest.get("status")
            runtime["latest_kind"] = latest.get("marketKind")
    d["runtime"] = runtime

    return d


def collect():
    status = {
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "updated_ts": int(time.time()),
    }
    status["miners"] = [collect_miner(m) for m in MINERS]

    # GitHub issue（主账户 re-enrol）
    try:
        issue = http_json(f"https://api.github.com/repos/{ISSUE_REPO}/issues/{ISSUE_NUM}")
        comments = http_json(
            f"https://api.github.com/repos/{ISSUE_REPO}/issues/{ISSUE_NUM}/comments?per_page=100"
        )
        others = [c for c in comments
                  if (c.get("user") or {}).get("login") != GITHUB_OWN_ACCOUNT]
        status["issue"] = {
            "state": issue.get("state"),
            "state_reason": issue.get("state_reason"),
            "comments": issue.get("comments"),
            "others_comments": len(others),
            "labels": [l["name"] for l in issue.get("labels", [])],
            "title": issue.get("title"),
        }
    except Exception as e:
        status["issue"] = {"error": str(e)}

    # faucet 赞助状态（全局）
    try:
        limits = http_json("https://faucet.flop.network/limits")
        sponsor = limits.get("sponsor", {}).get("miner", {})
        status["sponsor"] = {
            "status": sponsor.get("status"),
            "automatic_open": sponsor.get("automatic", {}).get("open"),
            "uncalibrated": sponsor.get("automatic", {}).get("uncalibrated"),
            "automatic_max": sponsor.get("automatic", {}).get("max"),
            "grace_hours": sponsor.get("automatic", {}).get("graceHours"),
            "stale": sponsor.get("stale"),
        }
    except Exception as e:
        status["sponsor"] = {"error": str(e)}

    return status


def primary(status):
    """取主账户矿工 dict（issue/校准/首单 TG 推送针对它）。"""
    for m in status.get("miners") or []:
        if m.get("addr") == PRIMARY_ADDR:
            return m
    return None


def main():
    status = collect()
    out_path = f"{WEB_DIR}/status.json"
    with open(out_path, "w") as f:
        json.dump(status, f, ensure_ascii=False, indent=2)

    # issue #3964 maintainer 动作检测
    issue = status.get("issue")
    if isinstance(issue, dict) and "state" in issue:
        cur = {k: issue.get(k) for k in ("state", "state_reason", "others_comments", "labels")}
        prev = load_json(ISSUE_STATE_FILE)
        save_json(cur, ISSUE_STATE_FILE)
        if prev is not None:
            changes = check_issue_change(prev, cur)
            if changes:
                tg_notify(
                    f"🔔 FLOP issue #{ISSUE_NUM} 有 maintainer 动作\n\n"
                    + "\n".join(changes)
                    + f"\n\nhttps://github.com/{ISSUE_REPO}/issues/{ISSUE_NUM}"
                )

    # 主账户校准恢复检测
    pm = primary(status)
    if pm:
        onchain = pm.get("onchain")
        if isinstance(onchain, dict) and "error" not in onchain and "not_found" not in onchain:
            cal = onchain.get("calibration") or {}
            phase = cal.get("phase")
            new_cap = None
            for e in (onchain.get("calibrationReport") or {}).get("events") or []:
                if (e.get("event") == "benchmark_burst_accepted"
                        and (e.get("blockNumber") or 0) > CALIB_INVALIDATED_BLOCK):
                    new_cap = e.get("capGflopsPerSec") or e.get("empiricalCapGflopsPerSec")
                    break
            cur = {"phase": phase, "cap": new_cap}
            prev = load_json(CALIB_STATE_FILE)
            save_json(cur, CALIB_STATE_FILE)
            if prev is not None:
                recovered = False
                msgs = []
                if phase == "Active" and prev.get("phase") == "Invalidated":
                    recovered = True
                    msgs.append(f"phase: {prev.get('phase')} → {phase}")
                if new_cap is not None and prev.get("cap") is None:
                    recovered = True
                    msgs.append(f"新校准 cap: {new_cap} GFLOP/s")
                if recovered:
                    tg_notify(
                        "✅ FLOP 矿工校准已恢复（re-enrol 生效，oracle 重新校准完成）\n\n"
                        + "\n".join(msgs)
                        + f"\n\n矿工: {PRIMARY_ADDR}\n"
                        + "面板: https://irisquant.ai/flop-miner/"
                    )

        # 主账户首单检测
        onchain = pm.get("onchain")
        if isinstance(onchain, dict) and "error" not in onchain and "not_found" not in onchain \
                and isinstance(onchain.get("work"), dict):
            work = onchain["work"]
            cur = {
                "settled": work.get("settled") or 0,
                "kind": (onchain.get("lastJob") or {}).get("kind") or "none",
            }
            prev = load_json(FIRST_JOB_STATE_FILE)
            save_json(cur, FIRST_JOB_STATE_FILE)
            if prev is not None:
                events = first_job_signal(prev, cur)
                if events:
                    tg_notify(
                        "🎉 FLOP 矿工首单接单！\n\n"
                        + "\n".join(events)
                        + f"\n\n矿工: {PRIMARY_ADDR}\n"
                        + "面板: https://irisquant.ai/flop-miner/"
                    )

        # flop-node 追平检测（主账户）
        node = pm.get("flop_node_sync")
        if isinstance(node, dict) and node.get("currentBlock") and node.get("highestBlock"):
            cur_b = node["currentBlock"]
            high = node["highestBlock"]
            if cur_b >= 1435873 and (high - cur_b) < 2000:
                flag_file = "/root/flop-monitor/flop_node_synced.flag"
                if not os.path.exists(flag_file):
                    tg_notify(
                        f"✅ FLOP 私有节点 flop-node 已追平链上（高度 {cur_b}，链上 {high}）\n\n"
                        "可切 FLOP_RPC=ws://flop-node:9944 根治 chain 检查限流问题"
                        "（切 RPC 需重启 worker，待限流解除后重启才安全）。"
                    )
                    open(flag_file, "w").close()

    ok = all(m.get("ssh_ok") for m in status["miners"])
    print(f"wrote {out_path} ({len(json.dumps(status))} bytes), "
          f"miners={[m['name'] + ':' + ('ok' if m['ssh_ok'] else 'FAIL') for m in status['miners']]}")


if __name__ == "__main__":
    sys.exit(main())
