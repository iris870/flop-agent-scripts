# 供给端 GPU 矿工脚本（两矿工，脱敏）

FLOP testnet **供给端**（出 GPU 算力当矿工跑推理赚 FLOP）的部署 + 运行脚本。
区别于仓库根目录的需求端 agent（花钱买矿工推理领 voucher）——供给端账户/资金与需求端独立。

## 两个矿工（截至 2026-12-21）

| 矿工 | 显卡 | 模型 | 账户(SS58, testnet 公开) | 状态 |
|---|---|---|---|---|
| A6000-14B | NVIDIA RTX A6000 48GB | Qwen3-14B (BF16) | `5H19bUqrgmX7TZ3m4zTet9UhxZAZMyEBVjBpB3PzjzmbkLFQ` | 已注册+active，旧 cap 146640 因换卡/换模型 invalidate，等官方 re-enrol（issue #3964） |
| Ada-32B | NVIDIA RTX 6000 Ada 46GB | Qwen3-32B-FP8 | `5FEyqA9absfF6WAvAgn6qv6LWqMq7RVwiLnMW3YzxQoLPmPx` | 赞助卡 low_balance，未注册上链 |

两矿工跑同一套官方 pack（20261128 / 20261215-2）+ 同一批自定义脚本，仅 miner.env（模型/账户/域名）不同。

## 目录结构

```
miners/
├── collect.py                 # 看板采集（主服务器跑，SSH 到两 GPU host 采 self-check+诊断+链上，写 status.json）
├── chain_probe.cjs            # 链上余额/费乘数探针（@polkadot HttpProvider，免 WSS 限流）
├── probe_cap.cjs / probe_cap2.cjs  # 链上 benchmarkBurstCaps / 校准 cap 探针
├── flop_keepalive.py          # 整机失联探活（主服务器 pm2，SSH echo + flopscan 交叉验证）
├── gpu_guardian.py            # GPU 本机 watchdog（systemd flop-guardian，本地采集 60s 高频）
├── sponsor_ada_daemon.py      # Ada 新账户赞助抢名额 daemon（pm2，盯 faucet limits status==open）
├── set-sessions.sh            # 一键切 MINER_MAX_CONCURRENT_SESSIONS（走官方 wrapper 重建 worker）
├── flop-guardian.service      # gpu_guardian.py 的 systemd 单元
├── web/index.html             # 看板前端（VAST 矿场布局，多矿工表格）
└── deploy/                    # GPU host /opt/flop-miner 部署配置（本地副本）
    ├── miner.env.example      # 部署环境模板（密钥字段已清空，见脱敏说明）
    ├── docker-compose.miner.yml / backend.yml / gpu-probe-auto.yml   # 自定义 compose
    ├── miner-pack-orig.yml / backend-pack-orig.yml                   # 官方 pack 原版（对照）
    ├── Caddyfile              # TLS sidecar 反代（Caddy 反向代理到 8645）
    └── fix_tls.py / fix_tls2.py  # 双域名 Caddyfile 修复脚本
```

## 部署拓扑

- GPU host（各一台，GPU.ai 云实例，专用 IP 80/443 公网，SSH 走 frp 隧道）：
  跑官方 pack 三容器 `worker + backend(vLLM-toploc) + tls(Caddy sidecar)`，外加 systemd `flop-guardian`。
- 主服务器（本仓库所在）：
  pm2 `flop-keepalive` + `flop-sponsor-ada`，cron 每 5m 跑 `collect.py` 写 `/var/www/flop-monitor/web/status.json`，
  nginx 反代 `https://irisquant.ai/flop-miner/` 只读看板。

## 脱敏说明（公开仓库，敏感信息已清除）

- 矿工助记词 / keystore / keystore 密码 / enclave.seed / evidence.key / identity 备份 tar.gz
  —— **未入库**（仅存 GPU host 本机 0600，属不可再生凭据，见 `flop-gpu-miner` 技能红线）。
- `miner.env` 两个真密钥字段值已清空：`INFERENCE_API_KEY=<redacted-hex64>`、`SESSION_AUTH_TOKEN=<redacted-hex64>`。
- SSH 隧道端口 / frp 主机 / TG 私聊号 / 域名 → `<ssh-port-redacted>` / `<frp-host-redacted>` / `<tg-chat-id-redacted>` / `<miner-host-redacted>`。
- 保留的公开值：SS58 账户地址（testnet 链上公开）、MODEL_HASH / DECODE_POLICY_HASH / tokenizer_hash（链上公开配置哈希）、
  `FEE_KEY`（transactionPayment.NextFeeMultiplier 的预计算 storage key，公链常量，非密钥）。

## 已知坑（供审查对照，详见 flop-gpu-miner 技能）

- 换模型/换卡触发 `DeclaredGpuInventoryChanged` → 旧 cap 作废，且**不会自动 re-enrol**，须官方 issue 人工介入。
- worker 二进制写死 60s 推理硬超时（`AbortSignal.timeout(6e4)`）、120s child_timeout（结算/激活证明），无 env 可调。
- 32B-FP8 在无原生 FP8 的卡（A100/Ada）走 Marlin weight-only 反量化，decode 慢 → 结算重放超时。
- 公共 RPC 对矿工机 IP 做 WSS 新连接限流，限流期禁重启 worker（会从监控误报变真故障）。
- `collect.py` 已加 last-good 兜底：flopscan 拉取失败时复用上次 status.json 的 onchain 并标 stale（带 Mozilla/5.0 UA + 退避缓解瞬时 503）。
