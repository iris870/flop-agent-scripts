#!/usr/bin/env bash
# 一键切换 MINER_MAX_CONCURRENT_SESSIONS 到任意值（如 6/10/12）
# 用法: ./set-sessions.sh <数字> [--force]
#   幂等改 miner.env + 用官方 wrapper 重建 worker（restart 不重读 env，必须 up -d）
#   复用官方 .flop-upgrade-*/compose wrapper（自动 export 镜像 pin digest）
set -euo pipefail
cd "$(dirname "$0")"

N=""
FORCE=0
for a in "$@"; do
  case "$a" in
    --force) FORCE=1 ;;
    *)
      if [[ "$a" =~ ^[0-9]+$ ]] && [[ "$a" -ge 1 ]]; then
        N="$a"
      else
        echo "未知参数: $a（须为正整数，如 6/10/12）" >&2
        exit 2
      fi
      ;;
  esac
done

if [[ -z "$N" ]]; then
  echo "用法: $0 <数字> [--force]   例: $0 8" >&2
  exit 2
fi

ENV_FILE="miner.env"
[[ -f "$ENV_FILE" ]] || { echo "找不到 $ENV_FILE" >&2; exit 1; }

# ---- 1) 活跃会话安全检查（避免打断正在进行的 TOPLOC 证明）----
if [[ "$FORCE" != "1" ]]; then
  WORKER_CID="$(docker ps -q --filter 'name=worker' | head -1)"
  ACTIVE=0
  if [[ -n "$WORKER_CID" ]]; then
    ACTIVE="$(docker logs --since 2m "$WORKER_CID" 2>/dev/null \
      | grep -cE 'turn [0-9]+|close\.activations|ack turn|da\.submit|settlement_repair|child_timeout' || true)"
  fi
  if [[ "${ACTIVE:-0}" -gt 0 ]]; then
    echo "检测到最近 2 分钟 worker 有活跃会话活动（${ACTIVE} 条），切换会打断正在进行的 TOPLOC 证明。"
    echo "确认无碍后加 --force 跳过此检查。"
    exit 3
  fi
fi

# ---- 2) 幂等设置 MINER_MAX_CONCURRENT_SESSIONS ----
if grep -q '^MINER_MAX_CONCURRENT_SESSIONS=' "$ENV_FILE"; then
  sed -i "s/^MINER_MAX_CONCURRENT_SESSIONS=.*/MINER_MAX_CONCURRENT_SESSIONS=$N/" "$ENV_FILE"
else
  echo "MINER_MAX_CONCURRENT_SESSIONS=$N" >> "$ENV_FILE"
fi

# ---- 3) 确认 compose 透传行存在 ----
grep -q 'MINER_MAX_CONCURRENT_SESSIONS: \${MINER_MAX_CONCURRENT_SESSIONS:-}' docker-compose.miner.yml \
  || { echo "docker-compose.miner.yml 缺少 MINER_MAX_CONCURRENT_SESSIONS 透传行，中止" >&2; exit 1; }

# ---- 4) 用官方 wrapper 重建（动态找最新 .flop-upgrade-*/compose，自动 export 镜像 pin）----
WRAPPER="$(ls -dt .flop-upgrade-*/compose 2>/dev/null | head -1)"
if [[ -z "$WRAPPER" ]]; then
  echo "找不到官方 .flop-upgrade-*/compose wrapper，中止" >&2
  exit 1
fi

"$WRAPPER" up -d --force-recreate worker

echo "完成: MINER_MAX_CONCURRENT_SESSIONS=$(grep '^MINER_MAX_CONCURRENT_SESSIONS=' "$ENV_FILE" | cut -d= -f2)"
