# FLOP testnet agent 脚本（脱敏公开版）

FLOP testnet 挖矿/领水/结算 agent 运行脚本，供代码审查用。敏感信息已脱敏。

## 文件

| 文件 | 用途 |
|---|---|
| `flop_loop.js` | 本机单钱包自动循环（Windows，阿酷腿B，VPN TUN 模式） |
| `flop_supervisor.py` | 云服务器多钱包选矿主逻辑（主服务器 + 香港腿C 部署） |
| `collect.py` | 看板数据采集（42 钱包状态 / fee / 矿工供给质量 / 胜率） |
| `miners/` | **供给端 GPU 矿工**（两矿工 A6000-14B + Ada-32B）部署+运行脚本，见 `miners/README.md` |

## 脱敏说明

- 住宅代理 IP + 端口 → `<ip-redacted>` / `<port-redacted>`
- 香港服务器 IP / VPN 出口 IP → `<host-redacted>` / `<vpn-ip-redacted>`
- 钱包私钥 / 助记词 / TG bot token 均运行时读外部文件，不在代码中
- 钱包地址为 testnet 公开地址（链上可查）

## 核心逻辑（供审查）

- **选矿**：目录 API × mailbox offer 交叉比对，按 `sr × gn_per_token` 期望 voucher 降序排序；
  白名单（14b / 8b / 32b）+ per-model sr 门槛（32b 用 0.5，因大模型推理慢 settle_rate 天然低一档，
  用 14b 的 0.6 一刀切 = 结构性挡死）
- **fee**：链上 `nextFeeMultiplier` 每 60s 动态刷新，`FEE_MARGIN = clamp(fee×0.012×1.3, 0.2, 1.25)`，
  推理门槛 = `cur_fee_margin + 0.6`
- **钱包分层**：首笔（voucher=0）走严格门槛 sr≥0.65 + settled≥1500；已结算走常规 sr≥0.6 + settled≥100
- **防自我竞争**：确定性分片（钱包地址哈希旋转候选起点）+ 矿工级短冷却 + 溢价选矿避开地板价肉搏
