#!/usr/bin/env python3
"""FLOP testnet 12 钱包统一监督器 —— 多钱包 + 各自住宅 IP（反女巫）+ gas 核算。

单钱包版(flop_supervisor.py.bak_single)只跑 wallet-1 且直连服务器 IP，已过时。
本版：12 钱包各自走住宅 IP(proxychains pc-N.conf) 领水 + 跑推理，balance 只读直连。

经济账(agent claim)：首笔 1 FLOP → 花 >=0.5 解锁 refill → refill 10 FLOP(24h cap 10)。
好矿工 minEscrow 3.5-6 FLOP；便宜矿工(0.5-0.9) settle_rate 0.0-0.15 不结算(只用来花 0.5 解锁 refill)。

反女巫红线：领水/推理必须各自住宅 IP，禁止钱包间转账。

守护：pm2 start flop_supervisor.py --name flop-supervisor --interpreter /usr/bin/python3
"""
import subprocess, json, time, os, urllib.request, random, threading, hashlib
from concurrent.futures import ThreadPoolExecutor

BASE = "/root/workspace/flop-testnet"
FLOP = "/root/.local/share/flop-cli/0.13.0/node_modules/.bin/flop"
PC4 = "/usr/bin/proxychains4"
NODE_BIN = "/root/.nvm/versions/node/v22.22.2/bin"
INDEXER = "https://mailbox.testnet.flop.network"
DIRECTORY = "http://19de86g6ehfgldkkda4064igi4.ingress.cpu.dal.aes.akash.pub/v1/directory/miners?ok=1"
RELAY_URL = "https://chat.flop.network/api/miner-relay"
FAUCET_LIMITS = "https://faucet.flop.network/limits"
FAUCET_HEALTH = "https://faucet.flop.network/health"
VOUCHER_LOOKUP = "https://live.138-201-203-184.sslip.io/api/lookup"  # 第三方只读页，读公共 RPC 的 voucher 余额

_cred = open(f"{BASE}/.proxy_cred").read().strip()
PROXY_USER, PROXY_PASS = _cred.split(":", 1)

# 12 钱包各绑一个住宅 IP（ledger.csv 同源）
IPS = {
    2: ("<ip-redacted>", "<port-redacted>"),
    3: ("<ip-redacted>", "<port-redacted>"),
    5: ("<ip-redacted>", "<port-redacted>"),
    6: ("<ip-redacted>", "<port-redacted>"),
    7: ("<ip-redacted>", "<port-redacted>"),
    8: ("<ip-redacted>", "<port-redacted>"),
    9: ("<ip-redacted>", "<port-redacted>"),
    10: ("<ip-redacted>", "<port-redacted>"),
    11: ("<ip-redacted>", "<port-redacted>"),
    14: ("<ip-redacted>", "<port-redacted>"),    # 新加坡
    17: ("<ip-redacted>", "<port-redacted>"),      # 德国
    18: ("<ip-redacted>", "<port-redacted>"),     # 法国
    19: ("<ip-redacted>", "<port-redacted>"),       # 加拿大
    22: ("<ip-redacted>", "<port-redacted>"),     # 韩国（复用 wallet-15）
    25: ("<ip-redacted>", "<port-redacted>"),     # 瑞典（原 <ip-redacted> 已失效，换空闲 IP）
    27: ("<ip-redacted>", "<port-redacted>"),      # 日本（复用 wallet-21）
    28: ("<ip-redacted>", "<port-redacted>"),    # 美国（复用 wallet-26）
    29: ("<ip-redacted>", "<port-redacted>"),   # 澳洲（复用 wallet-20）
    30: ("<ip-redacted>", "<port-redacted>"),    # 英国（复用 wallet-23 死钱包）
    31: ("<ip-redacted>", "<port-redacted>"),    # 美国PaloAlto（复用 wallet-24 死钱包）
}
# 活跃钱包（死钱包 1/4/12/13/15/16/20/21/26 已清走，其 IP 复用给 22~29）
WALLETS = [2, 3, 5, 6, 7, 8, 9, 10, 11, 14, 17, 18, 19, 22, 25, 27, 28, 29, 30, 31]

MODEL = "qwen/qwen3-14b"
ALLOWED_MODELS = ("qwen/qwen3-14b", "qwen/qwen3-8b", "qwen/qwen3-32b-fp8")  # 12-21 加 32b：32b 赛道 sr 天花板 ~0.6（大模型推理慢/60s超时多，settle_rate 天然低一档），按 14b/8b 的 0.6 门槛等于结构性挡死，故纳入白名单 + per-model 门槛（见 _min_rate_for_model）
GN_PER_TOKEN = {"qwen/qwen3-14b": 30, "qwen/qwen3-8b": 17, "qwen/qwen3-32b-fp8": 66, "qwen/qwen2.5-14b-instruct": 30, "qwen/qwen3-4b": 9, "qwen/qwen3-1.7b": 4}  # 每 token 算力（broker /v1/models gn_per_token 权威，12-21 实测）：voucher=G_n×2e-8，选矿按 sr×gn_per_token 期望排序。32b=66 非 81（81 是矿机侧 per-completion-token 实测，需求端 broker 报价口径是 66）
# 各模型常规选矿 sr 门槛：32b 动态（全网最高 sr × 0.85，clamp [0.45, 0.6]），其余固定 GOOD_MIN_RATE。
# 12-21 初版写死 32b=0.5，grok 审查建议动态化——模型生态变化（官方修超时/矿工换代）后 sr 天花板会漂，
# 跟随全网实时最高 sr 自适应：天花板涨→门槛涨（防垫底矿工进池），天花板跌→跌到 0.45 下限（不无脑放烂矿工）。
_MODEL_MAX_SR = {}  # 每模型全网最高 settle_rate（fetch_miners_with_offers 实时刷新）


def _min_rate_for_model(model):
    """32b 赛道 sr 天花板 ~0.6（大模型推理慢/60s 超时多，settle_rate 天然低一档），
    用 14b/8b 的 0.6 一刀切 = 结构性挡死。门槛 = 全网 32b 最高 sr × 0.85，clamp [0.45, 0.6]。
    无 32b 数据时回退 0.6（保守 = 不进池）。其余模型回退 GOOD_MIN_RATE。"""
    if model == "qwen/qwen3-32b-fp8":
        mx = _MODEL_MAX_SR.get(model, 0.6)
        return max(0.45, min(0.6, mx * 0.85))
    return GOOD_MIN_RATE
MAX_ESCROW = 1.5   # 矿工 minEscrow 上限（12-24 3.0→1.5）：凭证=min(escrow,G_n×2e-8)，单轮 G_n≈12万=0.0024 FLOP，escrow 从不钳制凭证，锁越多越亏（结算全额付矿工 85%+协议费 15%，不退）；1.5 覆盖低档 0.45~1.5 主流矿工（qwen3-14b esc 中位 1.25），排除 1.5~3.0 高锁档
GN_FACTOR = 2e-8   # 凭证公式（12-16 runtime 1014057）：voucher(FLOP)=G_n×2e-8，G_n=gn_per_token×(输入+输出 token)。反算 G_n=voucher_delta/GN_FACTOR
PREMIUM_FACTOR = 1.5  # 溢价选矿（12-19）：相对最低活价 ×1.5 上限，避开地板价肉搏（bot 秒抢最低价，次低价更可能成交）
ESCROW_BUFFER = 1.2  # 12-19 路B：下单 escrow 缓冲系数——maxFlop=实时minEscrow×1.2，留 20% 余量挡矿工秒级调价（竞态时 0.5→0.6/1.0→1.2 这类小幅涨价），避免「刚采样 0.5 下单已变 2.0」错位
HIGH_MODEL = "qwen/qwen2.5-14b-instruct"   # 厚钱包大额矿工池（8.3 escrow，settle 91%+，timeout 5%，vs 低门槛池被全网挤爆 timeout 20%+）——已由 HIGH_BAL_THRESHOLD=inf 停用
HIGH_BAL_THRESHOLD = float("inf")  # 大额池停用（12-17 晚：矿工协作结算对账大面积失败，escrow 4~6 被 burned 且 voucher 零增长，单笔放大 3 倍损失）；inf=所有钱包走低门槛池小额 escrow
MAX_TOKENS = "2048"
# 新代金券公式（12-16 runtime 1014057）：voucher = min(escrow, G_n × 2e-8)，G_n = 模型规模×(输入+输出 token)。
# "Reply OK." 8 token 只产生 ~324 G_n → 6.5e-6 voucher，纯烧 escrow+手续费。改为真实长输入+长输出任务，
# 让 G_n 从 ~324 提到 ~9 万量级（14B gn/token≈30，输入~1500+输出~1500）。escrow 仍锁矿工报价 minEscrow（最低档 0.45）。
PROMPT = (
    "你是一名资深的大模型推理系统工程师。请仔细阅读下面的技术文档，然后完成三项任务：\n"
    "1) 逐段总结：用 2-3 句话准确概括每一段的核心内容；\n"
    "2) 提炼要点：列出 10 条关键结论，每条一句话；\n"
    "3) 综合评析：分析文中方案的优点、局限与适用场景，给出你的专业判断。\n"
    "\n"
    "【技术文档】\n"
    "自回归大语言模型的推理服务是一个显存带宽受限（memory-bound）的计算过程。"
    "在解码阶段，模型每生成一个 token 都需要将全部权重从显存读取一次，"
    "因此单 token 的生成时间下限近似等于权重大小除以显存带宽，而非由峰值算力决定。"
    "以 32B 参数、FP8 量化（权重约 32GB）的模型为例，在显存带宽 1935 GB/s 的 A100 上，"
    "理论上限约为 60 token/s，而实际受 kernel 效率影响通常只有 40 到 50 token/s。\n"
    "权重量化是压缩模型体积、缓解带宽瓶颈的主要手段。INT8 与 FP8 量化将每个权重从 16 位"
    "压缩到 8 位，内存占用减半，理论吞吐翻倍。但量化会引入舍入误差：FP8 采用浮点表示，"
    "包含 4 位指数与 3 位尾数，相比 INT8 具有更宽的动态范围，对激活值中的异常值更鲁棒，"
    "因此成为 Hopper 与 Blackwell 架构的原生支持格式。\n"
    "并非所有硬件都原生支持 FP8 张量核。Ampere 架构的 A100 与 Ada 架构的 RTX 40 系列"
    "缺乏原生 FP8 GEMM kernel，只能通过 Marlin 等解量化方案在 BF16 精度下逐层反量化后再计算。"
    "这一过程使每步解码都多出一道反量化开销，实测会让 compute-heavy 负载的吞吐显著下降，"
    "甚至抵消权重量化带来的带宽收益。\n"
    "因此生产环境选型需综合权衡模型规模、显存带宽、量化格式的原生支持与解码延迟预算。"
    "对于自回归服务，显存带宽（HBM 优于 GDDR6）与 FP8 原生 kernel 支持，是比峰值算力更关键的决定因素。\n"
    "批处理能够在吞吐与延迟之间取得平衡：将并发请求的预填充阶段合并为矩阵乘以充分利用张量核；"
    "解码阶段则受带宽限制，并发请求共享带宽、各自的延迟随并发数线性摊薄。"
    "因此合理的并发数取决于单会话延迟预算与总吞吐目标的折中。\n"
    "在生产实践中，KV cache 的显存占用常成为隐藏瓶颈：长上下文请求的 KV 缓存随序列长度线性增长，"
    "若不设上限会迅速挤占权重所需显存。通过限制最大序列长度、启用前缀缓存与量化 KV cache，"
    "可在长上下文服务场景下显著提升并发能力。"
)

FAUCET_PG_THRESHOLD = 25    # pendingGrants < 25 才领水（越低越空，pg=0 真空窗碰运气）
POLL_INTERVAL = 15          # 主循环 tick
SLOW_INTERVAL = 300         # directory/offers/relay 慢采样
BALANCE_INTERVAL = 120      # 每钱包余额查询间隔（只读直连）
GOOD_MIN_ESCROW = 3.5       # 旧门槛已过时（12-10 实测有 minEscrow 0.5 的 qwen3-8b 好矿工），不再作硬门槛
GOOD_MIN_RATE = 0.6   # 常规选矿门槛（12-19 0.5→0.6：砍掉 sr 0.5~0.6 踩线矿工，它们 settle 率低还占容量，是并发抢单打满容量 MinerCapacityFullyReserved 的主角；实测 0.6 仍有 19 个好矿工，不会枯竭）
FIRST_RUN_STRICT_BAL = 1.5    # 首笔薄余额阈值：低于此用严格选矿（只够开一次 0.5 档，选烂矿工=必死）
FIRST_RUN_MIN_RATE = 0.65     # 首笔严格门槛：settle_rate 下限（严于常规 GOOD_MIN_RATE=0.6）
FIRST_RUN_MIN_SETTLED = 1500  # 首笔严格门槛：24h settled 下限（高活跃矿工，实测 0.5 档有 8 个满足 settled 2100+）
MIN_SETTLED_REGULAR = 100    # 常规模式 24h settled 下限（12-20 加）：样本量地板。sr=1.0 但 settled 7~65 的
                             # 「伪好矿工」sr 是极小样本的统计假象，协作结算对账失败烧 escrow（5Exezp/5ECKH
                             # 今日 13/17 次）。settled>=100 才信 sr，剔除新建未验证矿工。
MIN_ESCROW_FLOOR = 0.45     # offer minEscrow 下限：0.45~0.49 档有 8 个高质量矿工(sr 0.64-0.78)，0.5 一刀切会误伤导致候选枯竭；<0.45 的促销矿工(0.1/0.25/0.4)容量满/timeout 仍剔除
MIN_INFER_BAL = 0.9         # 【已废弃为绝对下限参考，实际用 min_infer_bal_dynamic()】旧固定底数：fee 低时 0.9 合理，但 fee 100x 时严重偏低
FEE_MARGIN = 0.65           # 结算手续费缓冲【静态兜底值】，动态值由慢采样 fetch_fee_multiplier() 刷新（fee×0.012，见 FEE_MARGIN_MIN/FEE_MARGIN_MAX）
FEE_MARGIN_MIN = 0.2        # 动态手续费下限（fee 极低时也别低于 0.2，保底覆盖 open ~0.05-0.08 + 余量）
FEE_MARGIN_MAX = 1.25       # 动态手续费上限（封顶到 80x×0.012×1.3=1.248；1.25 封顶已覆盖 100x 天花板实际手续费 1.2）
FEE_VOLATILITY_BUFFER = 1.3  # 手续费波动缓冲：fee 分钟级波动（35x~45x），预算按 est×1.3 留余量
FEE_REFRESH_INTERVAL = 60    # 决策时实时 fee 查询最小间隔（防 subprocess 过频）
SETTLING_CHECK_AFTER = 2700    # settling 回查等待：timeout 锁 escrow 后 maxDuration 1200 块(≈40min)内必有结局，45min 后回查确认 settled/refunded/锁死
SETTLING_MAX_RECHECK = 6       # settling 回查最多重挂次数（voucher/余额查询失败无法判时），超过强制清标记防看板再冻结
cur_fee_margin = FEE_MARGIN  # 运行时动态手续费（模块级全局，main 里慢采样刷新）
cur_fee_mult = None          # 运行时 fee 倍数（模块级全局，慢采样/决策时刷新）
_last_fee_fetch = 0.0        # 上次决策时实时 fee 查询时间戳
cur_open_fee = None           # 运行时 open 手续费精确预估（fee×0.012 无 buffer），结算汇报拆账用（12-24）
SETTLE_RATE_RECOVER = 0.8
COOLDOWN_RUN = 1800         # 每钱包成功结算后冷却（12-19 路B：1h→30min，堆吞吐——22% 成功率下缩短冷却提高绝对成功次数，先保守 30min）
MAX_PARALLEL_SESSIONS = 3   # 并行 session 数上限（12-19 路B 3→5→回退 3：提并发在 offer 竞态是负优化——5钱包并发选同一矿工打满容量 MinerCapacityFullyReserved 暴增 + 并发拉 mailbox 触发 503；配合 fetch_fresh_miners 双检锁，3 并发已够）
SESSION_START_GAP = 12      # 相邻 session 启动错峰下限（秒，提示 12s；主循环 tick 15s 天然满足）
FAUCET_OP_GAP = (180, 300)  # 真空窗内领水错峰间隔（降频：20-45s→180-300s，防 retry-in-loop 触发 ban）
FAUCET_BUSY_BACKOFF = 600   # 503 busy 后该钱包退避 10 分钟，不再同窗口重复撞
MAX_FAUCET_PER_WINDOW = 2   # 每个真空窗最多 2 个钱包尝试领水（12 连发→最多 2）
INFER_FAIL_BACKOFF = 30     # 推理失败后退避（12-19 阶段1：300→30s——有 fetch_fresh_miners 下单前实时刷新，不再依赖慢采样 300s 刷矿工池；30s 让钱包快速重试，配合失败秒切提高有效尝试密度）
OFFER_CONTEND_COOLDOWN = 120    # OfferNonceUsed 矿工冷却（2 分钟）：offer nonce 已死，等矿工挂新 offer，别从陈旧快照立刻重选同一个白烧手续费
CAPACITY_FULL_COOLDOWN = 900    # MinerCapacityFullyReserved 矿工冷却（15 分钟）：容量满，反复撞只白烧手续费
OPEN_UNKNOWN_COOLDOWN = 900     # "offer open outcome unknown" 矿工冷却（15 分钟）：open tx 结果未知，等 finality 后余额判真，别立即重试白烧/双锁
FEE_CONGESTION_FAIL_BACKOFF = 600  # fee>90x 拥堵期失败退避（10 分钟）：最高手续费档反复撞竞态/容量白烧，降频减少烧钱
# —— 多轮 LongSession（12-24 P2）：同通道多轮累积 G_n，凭证 10-30x 放大（单轮 0.0024 死路）——
MULTITURN_ENABLED = False        # 多轮开关（默认关）：fee 回落后实测跑通再开
MULTITURN_MAX_FEE = 50           # 多轮仅在 fee<=此值启用（open fee ~0.6 才划算，多轮放大才有正期望）
MULTITURN_TURNS = 8              # 多轮轮数（8~12，社区实测 12 轮常见 0.3+ 凭证）
MULTITURN_SCRIPT = f"{BASE}/flop_multiturn.js"
MULTITURN_NODE = "/root/.nvm/versions/node/v22.22.2/bin/node"
MULTITURN_NODE_PATH = "/root/.local/share/flop-cli/0.13.0/node_modules"
# 注：多轮 SDK 走 wss 直连（不走 proxychains），反女巫 IP 隔离待实测验证（open tx 链上身份为主，IP 影响 faucet 限流）
# —— 高 fee 硬停阈值（12-24 P0）：单轮 voucher 0.0024 << open fee 1.2，fee>=此值正期望为负，停单止损 ——
FEE_HALT_THRESHOLD = 90
NOTIFY_FAUCET_COOLDOWN = 300
NOTIFY_RECOVER_COOLDOWN = 21600
ADDR_COOLDOWN = 86400       # 地址 24h 冷却（RATE_LIMITED retry_after≈86000）
INDEXER_LAG_MAX = 5         # faucet indexer 落后块数上限（Grok 门槛，超过则领水白领）

LOG = f"{BASE}/flop_supervisor.log"
STATE = f"{BASE}/flop_supervisor_state.json"
RESULT = f"{BASE}/flop_supervisor_result.json"
TG_CFG = os.path.expanduser("~/.config/dhorse/tg.txt")
FLOP_UNIT = 10 ** 18
BLACKLIST = {}  # 失败/超时/退款矿工黑名单 {addr: {"reason","ts"}}，持久化到 state；48h 过期自动放行（12-21 grok 审查建议：好矿工偶发一次对账失败不该永久封死）
BLACKLIST_TTL = 48 * 3600  # 黑名单过期 48h：过期放行后由 GOOD_MIN_RATE + MIN_SETTLED_REGULAR 门槛重新筛（烂矿工仍被挡、恢复的好矿工重新可选，重评估由门槛天然兜底）


def _blacklisted(addr):
    """黑名单判定：48h 过期自动放行。放行后矿工须重新过 pick 阶段的 sr/settled 门槛
    （GOOD_MIN_RATE + MIN_SETTLED_REGULAR），烂矿工仍被挡、恢复的好矿工重新可选——
    即 grok 建议的「过期 + 重评估」，重评估动作由选矿门槛天然兜底，无需另存 settled 基线。"""
    b = BLACKLIST.get(addr)
    if not b:
        return False
    if time.time() - b.get("ts", 0) < BLACKLIST_TTL:
        return True  # 未过期，仍拉黑
    del BLACKLIST[addr]
    log(f"黑名单矿工 {addr[:16]}... 过期 {BLACKLIST_TTL // 3600}h，重新放行（后续 sr/settled 门槛兜底）")
    return False
MINER_HISTORY = {}  # 本地矿工成功/失败历史 {addr: {"success": N, "fail": N}}，持久化到 state，选矿辅排序用（我们打通过优先）
MINER_COOLDOWN = {}  # 矿工级短冷却 {addr: {"until": ts, "reason": str}}，持久化到 state；offer 竞态/容量满后短冷却该矿工
RESULT_LOCK = threading.Lock()  # RESULT 文件读-改-写保护（并行 session 完成时并发写）


def log(msg):
    line = f"[{time.strftime('%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(LOG, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass


def load_tg():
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


def tg_notify(text):
    token, chat = load_tg()
    if not token or not chat:
        log("TG 配置缺失，跳过通知")
        return False
    try:
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        data = json.dumps({"chat_id": chat, "text": text}).encode()
        req = urllib.request.Request(url, data=data,
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=15)
        return True
    except Exception as ex:
        log(f"TG 通知失败: {ex}")
        return False


def load_state():
    try:
        with open(STATE) as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(s):
    try:
        with open(STATE, "w") as f:
            json.dump(s, f)
    except Exception as ex:
        log(f"状态保存失败: {ex}")


def http_json(url, timeout=45):
    req = urllib.request.Request(url, headers={"User-Agent": "flop-super/2.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.load(r)
    except Exception as ex:
        log(f"HTTP 失败 {url}: {ex}")
        return None, None


def pending_grants():
    st, d = http_json(FAUCET_LIMITS, timeout=20)
    if not d:
        return None
    try:
        return int(d["faucet"]["pendingGrants"])
    except Exception:
        return None


def fetch_health():
    st, d = http_json(FAUCET_HEALTH, timeout=20)
    return d


def fetch_vouchers(addr):
    """查 agent/miner voucher 余额（第三方只读页，读公共 RPC）。失败返回 None（不阻塞主流程）。"""
    try:
        st, d = http_json(f"{VOUCHER_LOOKUP}?address={addr}", timeout=20)
        if not d:
            return None
        vouchers = d.get("vouchers", {})
        return {
            "agent": vouchers.get("agent"),
            "miner_inference": vouchers.get("miner_inference"),
        }
    except Exception:
        return None


def claim_gate(health):
    """领水门（Grok 门槛对齐）：全部满足才领。返回 (pass, reason)。"""
    if not health:
        return False, "health_unreachable"
    if health.get("ready") is not True:
        return False, "faucet_not_ready"
    deps = health.get("dependencies", {}) or {}
    if deps.get("signer", {}).get("ok") is not True:
        return False, "signing_held"
    idx = deps.get("indexer", {}) or {}
    lag = (idx.get("details", {}) or {}).get("lagBlocks")
    if lag is None or lag > INDEXER_LAG_MAX:
        return False, f"indexer_lag={lag}"
    status = ((deps.get("funding", {}) or {}).get("faucet", {}) or {}).get("status")
    if status and status != "open":
        return False, f"faucet_status={status}"
    return True, "ok"


def full_balance(n):
    """完整余额（含 reserved），只读直连。失败返回 None。"""
    addr = wallet_addr(n)
    res = run_flop(n, ["balance", addr, "--json"], timeout=120, via_proxy=False)
    if "free" not in res:
        return None
    return res


def spend_gate(full):
    """花费门（Grok 门槛对齐）：reserved==0 才能开新通道。返回 (pass, reason)。"""
    if not full:
        return False, "balance_unreachable"
    try:
        reserved = int(full.get("reserved") or 0)
    except Exception:
        reserved = 0
    if reserved > 0:
        return False, f"reserved={reserved}"
    return True, "ok"


def conf(n, ip, port):
    p = f"{BASE}/pc-{n}.conf"
    with open(p, "w") as f:
        f.write("strict_chain\ntcp_read_time_out 30000\ntcp_connect_time_out 15000\n[ProxyList]\n"
                f"http {ip} {port} {PROXY_USER} {PROXY_PASS}\n")
    os.chmod(p, 0o600)
    return p


def wallet_addr(n):
    return json.load(open(f"{BASE}/wallet-{n}/wallet.json")).get("address", "?")


def run_flop(n, args, timeout=300, via_proxy=True):
    """跑 flop CLI。via_proxy=True 走该钱包住宅 IP（领水/推理必须），False 直连（balance 只读）。"""
    pw = open(f"{BASE}/wallet-{n}/.passwd").read().strip()
    if via_proxy:
        ip, port = IPS[n]
        c = conf(n, ip, port)
        base = [PC4, "-q", "-f", c]
    else:
        base = []
    base += [FLOP, "--network", "testnet", "--keystore", f"{BASE}/wallet-{n}/wallet.json",
             "--password-env", "FLOP_KEY_PASSWORD", "--rpc-timeout", "60000"] + args
    env = dict(os.environ)
    env["FLOP_KEY_PASSWORD"] = pw
    env["PATH"] = f"{NODE_BIN}:{env.get('PATH', '')}"
    try:
        r = subprocess.run(base, capture_output=True, text=True, timeout=timeout, env=env)
    except subprocess.TimeoutExpired:
        return {"_raw": f"timeout>{timeout}s"}
    blob = (r.stdout or "") + "\n" + (r.stderr or "")
    # 过滤日志行：CLI 失败 JSON 在 stderr（printError 走 console.error），前后混有 @polkadot 的
    # RPC-CORE/API-WS 日志（submit 阶段失败时含 { 会干扰 find("{")）+ node SIGABRT 的 core dump 提示。
    lines = [l for l in blob.splitlines()
             if not l.startswith("[proxychains]") and "Aborted" not in l
             and "core dumped" not in l and "dumped core" not in l
             and "DLL init" not in l
             and not l.startswith(("RPC-CORE:", "API-WS:", "Failed WS Request", "@polkadot"))
             and not l.strip().startswith(("timeout:", "20"))]
    text = "\n".join(lines)
    obj = _extract_json_object(text)
    if obj is not None:
        return obj
    return {"_raw": text[-400:]}


def _extract_json_object(text):
    """括号配平提取 CLI 输出 JSON：遍历每个 { 配平到匹配的 }（正确跳过字符串内 {），
    逐个 json.loads，优先返回含 code/ok 字段的 CLI 输出对象（printError 的错误 JSON 必有 code），
    兜底返回第一个配平成功的对象。比 find("{")+rfind("}") 健壮——前置日志行含 { 也不会抓错。"""
    n = len(text)
    fallback = None
    for start in range(n):
        if text[start] != "{":
            continue
        depth = 0
        in_str = False
        escape = False
        for i in range(start, n):
            c = text[i]
            if in_str:
                if escape:
                    escape = False
                elif c == "\\":
                    escape = True
                elif c == '"':
                    in_str = False
            else:
                if c == '"':
                    in_str = True
                elif c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                    if depth == 0:
                        try:
                            obj = json.loads(text[start:i + 1])
                        except Exception:
                            break   # 这个 { 配平了但不是合法 JSON，试下一个 {
                        if fallback is None:
                            fallback = obj
                        if isinstance(obj, dict) and ("code" in obj or "ok" in obj):
                            return obj   # CLI 输出对象（含 code/ok），优先返回
                        break   # 配平成功但不是 CLI 输出（如日志里的 {json}），试下一个 {
        # depth 未归零 = 没配平成功，继续下一个 {
    return fallback


def check_balance(n):
    """只读余额（直连，不占住宅 IP 额度）。失败返回 None（查不到 != 0）。"""
    addr = wallet_addr(n)
    res = run_flop(n, ["balance", addr, "--json"], timeout=120, via_proxy=False)
    if "free" not in res:
        return None
    try:
        return int(res["free"])
    except Exception:
        return None


def fetch_fee_multiplier():
    """查链上 nextFeeMultiplier → 换算 open 手续费预估（FLOP）。失败返回 None。

    @polkadot 直连（不占住宅 IP，只读）。实测 open 手续费 ≈ 0.012 FLOP/每 x：
    54.5x→0.62~0.656, 49.7x→0.549, 16x→0.15。
    """
    env = dict(os.environ)
    env["NODE_PATH"] = "/root/.local/share/flop-cli/0.13.0/node_modules"
    node22 = f"{NODE_BIN}/node"
    try:
        r = subprocess.run([node22, f"{BASE}/flop_fee.cjs"],
                           capture_output=True, text=True, timeout=60, env=env)
    except subprocess.TimeoutExpired:
        log("查 fee 超时（>60s，公共 RPC 拥堵），回退静态 FEE_MARGIN")
        return None, None
    for line in r.stdout.splitlines():
        try:
            d = json.loads(line)
            if "multiplier" in d:
                return d["multiplier"], d.get("est_open_fee")
        except Exception:
            pass
    return None, None


def faucet_ok(res):
    return (res.get("status") == 200 and res.get("tx_hash")) or \
           res.get("transfer") == "included"


def _http_json_retry(url, timeout=45, retries=3, backoff=5):
    """http_json + 重试（mailbox/目录 API 抖动频繁：503/IncompleteRead）。"""
    last = (None, None)
    for i in range(retries):
        st, d = http_json(url, timeout=timeout)
        if d:
            return st, d
        last = (st, d)
        if i < retries - 1:
            time.sleep(backoff)
    return last


def fetch_miners_with_offers():
    """交叉比对：目录矿工 × mailbox 有 signed offer。返回按 minEscrow 升序。"""
    st, d = _http_json_retry(DIRECTORY, timeout=30)
    if not d:
        return []
    dir_map = {}
    for m in d.get("miners", []):
        s = m.get("sessions_24h") or {}
        _model = m.get("model", "")
        _sr = s.get("settle_rate") or 0
        _settled = s.get("settled") or 0
        # 每模型全网最高 sr（32b 动态门槛用，12-21 grok 建议）：只统计 settled >= MIN_SETTLED_REGULAR 的矿工，
        # 防 settled=3、sr=1.0 的极小样本新矿工把天花板抬到 1.0（伪好矿工统计假象，与 pick 阶段 MIN_SETTLED_REGULAR 同源）
        if _settled >= MIN_SETTLED_REGULAR and _sr > _MODEL_MAX_SR.get(_model, 0):
            _MODEL_MAX_SR[_model] = _sr
        dir_map[m.get("miner", "")] = {
            "settle_rate": _sr,
            "settled": _settled,
            "model": m.get("model", ""),
            "endpoint": m.get("endpoint", ""),
            "busy": m.get("busy") or False,
            "stale_ad": m.get("stale_ad") or False,
            "latency_ms": m.get("latency_ms") or 9999,
            "timed_out": s.get("timed_out") or 0,
        }
    offers = {}
    offset = 0
    while True:
        # mailbox 分页抖动 503，单页重试 3 次
        st, o = _http_json_retry(f"{INDEXER}/api/session-offers?limit=100&offset={offset}", timeout=30)
        if not o:
            break
        rows = o.get("data", [])
        if not rows:
            break
        for r in rows:
            of = r["offer"]
            addr = of["miner"]
            esc = float(of["minEscrow"]) / FLOP_UNIT
            if addr not in offers or esc < offers[addr][0]:
                offers[addr] = (esc, of.get("modelHash", ""), of.get("precision", 2))
        if not o.get("pagination", {}).get("hasMore"):
            break
        offset += 100
        if offset > 3000:
            break
    out = []
    for addr, (esc, mh, prec) in offers.items():
        dm = dir_map.get(addr)
        if not dm:
            continue
        # 过滤：模型白名单 + minEscrow 下限 + 非黑名单 + 矿工健康（不忙/广告没过期/延迟低）
        if dm["model"] not in ALLOWED_MODELS or esc < MIN_ESCROW_FLOOR or _blacklisted(addr):
            continue
        if dm["busy"] or dm["stale_ad"] or dm["latency_ms"] > 2000:
            continue
        # （12-19 删除超时率过滤 timed_out/settled>0.5：它误杀 sr>=0.5 但 timeout 偏高的大吞吐矿工。
        #  数学上 sr>=0.5 ⇒ settled>=timeout+stuck ⇒ ratio=timeout/settled<1.0，而 pick 里的
        #  GOOD_MIN_RATE=0.5 / FIRST_RUN_MIN_RATE=0.65 已砍掉所有 sr<0.5 烂矿工，超时率过滤与之
        #  冗余且误杀 8b 的 4 个 sr0.63~0.65 好矿工。timeout 只白等不烧钱(escrow 退回)，真正烧钱的是
        #  settled_no_voucher(已有 voucher_delta<=0 判据)，故以 settle_rate 为唯一健康门槛。）
        settled = dm["settled"]
        out.append((addr, esc, dm["settle_rate"], dm["settled"], dm["model"], dm["endpoint"]))
    out.sort(key=lambda x: x[1])
    return out


_fresh_offer_cache = {"ts": 0.0, "miners": []}
_fresh_offer_lock = threading.Lock()


def fetch_fresh_miners(max_age=30.0):
    """下单前实时刷新候选池（30s 缓存）：慢采样 300s 缓存已 73% 失效——offer 秒级被 bot 抢
    （消失/下架）+ 矿工 minEscrow 暴涨（实测 0.5→10.0），下单时旧 minEscrow 匹配失败
    （"no live signed offer matches"）。并行钱包共享 30s 内一次拉取，失败回退缓存。
    双检锁（12-19 Bug1 修复）：缓存命中零锁竞争；未命中才加锁，防 5 线程并发拉 mailbox
    （22:00 后并发拉取触发 503 暴增 + 5 钱包选同一矿工打满容量 MinerCapacityFullyReserved 暴增）。"""
    now = time.time()
    cached = _fresh_offer_cache["miners"]
    if cached and now - _fresh_offer_cache["ts"] < max_age:
        return cached
    with _fresh_offer_lock:
        cached = _fresh_offer_cache["miners"]
        if cached and now - _fresh_offer_cache["ts"] < max_age:
            return cached
        fresh = fetch_miners_with_offers()
        if fresh:
            _fresh_offer_cache["ts"] = time.time()
            _fresh_offer_cache["miners"] = fresh
        return _fresh_offer_cache["miners"]


def check_relay():
    st, d = http_json(RELAY_URL, timeout=20)
    if not d:
        return None
    data = d.get("data", [])
    return len(data) if isinstance(data, list) else None


def pick_miner_candidates(miners, bal_flop, limit=4, first_run=True, seed=None):
    """返回候选矿工列表（miners 已过滤模型 + minEscrow 下限）。
    settle_rate 降序、同 rate minEscrow 升序、预算内（minEscrow <= 余额 - 手续费缓冲）。
    分层（12-17 新增）：厚钱包(余额>=HIGH_BAL_THRESHOLD)走 HIGH_MODEL 大额池（8.3 escrow，
    settle 91%+ timeout 5%，高门槛避开全网拥堵）；薄钱包走 MODEL 低门槛池（0.3~7 escrow 解锁 refill）。
    真首笔（first_run=True，voucher=0）用更严门槛（sr>=0.65 且 settled>=1500），已结算钱包（voucher>0）用常规门槛，
    且绝不用烂矿工——去掉「good 空时 fallback 到 affordable 不限 rate」的旧逻辑
    （wallet-13/15/16 正是被 sr=0.000 的促销烂矿工坑到 MinerCapacityFullyReserved 锁死）。
    seed（钱包地址）：确定性分片起点——不同钱包（跨主/港服务器）从不同位置取候选，
    避免 40+ 钱包同时抢同一个 top 矿工（OfferNonceUsed / 容量满的自我竞争根因，12-20）。
    """
    if not miners:
        return []
    # 剔除矿工级短冷却（offer 竞态/容量满），避免立刻重选刚失败白烧的矿工
    now = time.time()
    miners = [m for m in miners
              if not (m[0] in MINER_COOLDOWN and MINER_COOLDOWN[m[0]].get("until", 0) > now)]
    if not miners:
        return []
    budget = bal_flop - cur_fee_margin
    # 候选模型白名单（12-19）：HIGH_MODEL 大额池已停用（HIGH_BAL_THRESHOLD=inf），候选即 14b+8b 混排，
    # 按期望 voucher（sr×gn_per_token）降序 + minEscrow 升序选优，14b 权重(30)天然压过 8b(17)；预算内
    # （minEscrow <= 余额-手续费缓冲）且 <= MAX_ESCROW（锁资金上限）。
    affordable = [m for m in miners if m[4] in ALLOWED_MODELS and m[1] <= budget and m[1] <= MAX_ESCROW]
    if not affordable:
        return []
    if first_run:
        good = [m for m in affordable
                if m[2] >= FIRST_RUN_MIN_RATE and m[3] >= FIRST_RUN_MIN_SETTLED]
    else:
        good = [m for m in affordable
                if m[2] >= _min_rate_for_model(m[4])
                and m[3] >= MIN_SETTLED_REGULAR]
    if not good:
        return []
    # 溢价选矿（12-19）：相对最低活价 × PREMIUM_FACTOR 上限，避开地板价肉搏——最低价 offer 被 bot 秒抢，
    # 次低价（+20~50%）更可能成交；上限仍受 MAX_ESCROW 绝对顶约束（锁资金保护）。
    min_price = min(m[1] for m in good)
    max_price = min(MAX_ESCROW, min_price * PREMIUM_FACTOR)
    good = [m for m in good if m[1] <= max_price]
    # 排序：期望 voucher(-sr×gn_per_token) 主键 → 本地成功率(我们打通过优先) → minEscrow 升序
    def _local_score(addr):
        h = MINER_HISTORY.get(addr)
        if not h or (h.get("success", 0) + h.get("fail", 0)) == 0:
            return 0.0
        return h["success"] / (h["success"] + h["fail"])
    good.sort(key=lambda x: (-x[2] * GN_PER_TOKEN.get(x[4], 0), -_local_score(x[0]), x[1]))
    if seed and len(good) > 1:
        # 确定性分片：按钱包地址哈希旋转候选起点，不同钱包（跨服务器）取不同 top 矿工，
        # 避免 40+ 钱包同时抢同一个最优矿工（OfferNonceUsed 竞态 + 容量满的自我竞争根因）。
        off = int.from_bytes(hashlib.sha256(seed.encode()).digest()[:4], 'big') % len(good)
        good = good[off:] + good[:off]
    return good[:limit]


def run_inference(n, miner, min_escrow, endpoint, bal_before, model=MODEL, fail_attempts=0):
    """offer 通道跑一次 verified inference（走住宅 IP）。返回 (结算成功?, 净支出 FLOP)。

    fail_attempts：本轮在此之前 open 失败（烧手续费、escrow 未锁）的次数，结算汇报拆账用（12-24）。
    """
    # 托管额对齐检查：escrow = max(minEscrow, 0.5) × ESCROW_BUFFER（留 20% 缓冲挡矿工调价）
    bal_flop = bal_before / FLOP_UNIT if bal_before is not None else 0.0
    escrow = max(min_escrow, 0.5) * ESCROW_BUFFER
    budget = bal_flop - cur_fee_margin
    if escrow > budget:
        # 缓冲后超预算，退回无缓冲（仍能成交优先于完美缓冲）
        escrow = max(min_escrow, 0.5)
        if escrow > budget:
            log(f"[wallet-{n}] 托管额不对齐：escrow{escrow} > 余额{bal_flop:.4f}-手续费{cur_fee_margin:.3f}，跳过")
            return False, None
    max_flop = f"{escrow:.4f}"
    args = ["session", "run", "--miner", miner, "--model", model,
            "--via", "offer", "--indexer", INDEXER,
            "--max-flop", max_flop, "--max-tokens", MAX_TOKENS,
            "--prompt", PROMPT, "--json"]
    if endpoint:
        args += ["--endpoint", endpoint]
    log(f"[wallet-{n}] session run: miner={miner[:20]}... escrow={max_flop} FLOP (offer 通道)")
    # 结算前查 voucher 基线（判定结算是否真 mint；只读失败不阻塞）
    vch_before = fetch_vouchers(wallet_addr(n))
    voucher_before = vch_before.get("agent") if vch_before else None
    sres = run_flop(n, args, timeout=300, via_proxy=True)
    if "settle_tx" in sres:
        # gas 核算：结算后查余额，net = 之前 - 之后（链上实测 escrow 全额结算消耗：矿工 85% + 协议费 15%，不退）
        time.sleep(5)
        bal_after = check_balance(n)
        bal_before_f = bal_before / FLOP_UNIT if bal_before is not None else None
        bal_after_f = bal_after / FLOP_UNIT if bal_after is not None else None
        net = (bal_before_f - bal_after_f) if (bal_before_f is not None and bal_after_f is not None) else None
        # —— 结算判据（12-19 改，新公式口径）：voucher = min(escrow, G_n x 2e-8) ——
        # 新公式下正常结算 voucher 增量 = G_n x 2e-8（8 token 极小计算只给 6.48e-6），天然
        # 远小于 escrow（escrow 是结算退回的托管额，不是凭证）。旧判据「< escrow*0.5 拉黑」
        # 会把所有正常结算误判成「escrow 被 burned」——实测 6.15 escrow 只涨 0.000006 正是
        # 新公式的正常结果（大 escrow + 极小计算量），不是矿工对账失败。
        # 正确判据：voucher 增量 <= 0 = 矿工未产生凭证（不 serve 退款 / 对账失败 burned），拉黑；
        # 增量 > 0 = 正常结算（无论多小都算真凭证）。
        vch = fetch_vouchers(wallet_addr(n))
        voucher_after = vch.get("agent") if vch else None
        voucher_delta = None
        if voucher_before is not None and voucher_after is not None:
            try:
                voucher_delta = float(voucher_after) - float(voucher_before)
            except Exception:
                voucher_delta = None
        if voucher_delta is not None and voucher_delta <= 0:
            # 观察降权（12-24 P1）：timeout 后矿工 settle / voucher 索引延迟会误杀好矿，
            # 第一次 delta<=0 只降权（fail+1，选矿排序 _local_score 降），连续 2 次才拉黑。
            _h = MINER_HISTORY.setdefault(miner, {"success": 0, "fail": 0})
            _h["fail"] += 1
            fail_n = _h["fail"]
            if fail_n >= 2:
                BLACKLIST[miner] = {"reason": f"settled_no_voucher_x{fail_n}(delta={voucher_delta:.6f})", "ts": time.time()}
                log(f"[wallet-{n}] ⛔ 结算存疑（连续 {fail_n} 次 voucher 零增长），拉黑矿工 {miner[:20]}...："
                    f"不 serve 退款或对账失败 escrow burned")
                tg_notify(f"⛔ FLOP wallet-{n} 结算存疑（连续 {fail_n} 次 voucher 零增长，拉黑矿工）\n"
                          f"miner: {miner[:24]}...\n"
                          f"escrow: {max_flop} FLOP  净支出: {net} FLOP\n"
                          f"voucher 增量: {voucher_delta:.6f}（应 > 0）\n"
                          f"settle_tx: {sres.get('settle_tx', '')}")
            else:
                log(f"[wallet-{n}] ⚠️ 结算存疑（第 {fail_n} 次 voucher 零增长，降权观察，连续 2 次才拉黑）: "
                    f"miner={miner[:20]}... delta={voucher_delta:.6f}")
            return "settled_no_voucher", net
        # —— 本单成本拆解（12-24）：链上实测 offer 通道结算 escrow 全额消耗（minerPaid 85% + ValidatorFeeAccrued
        # 14% + AuditFeeEarmarked 1%），不存在「escrow 退回」。net 余额差裹了本轮前置 open 失败的手续费，
        # 拆成「本单净支出 = escrow + open 手续费」与「前置 open 失败烧手续费」两笔分别报。
        open_fee = cur_open_fee if cur_open_fee else cur_fee_margin
        try:
            escrow_val = float(max_flop)
        except Exception:
            escrow_val = 0.0
        unit_cost = escrow_val + open_fee   # 本单净支出（估算，不含前置失败损耗）
        # G_n 反算（12-24）：凭证=G_n×2e-8，voucher_delta 是本单链上 mint 增量（同钱包串行下单，
        # delta 即本单）；G_n=voucher_delta/2e-8，上报真实算力产出，闭环验证 prompt/参数改动的凭证收益。
        gn = voucher_delta / GN_FACTOR if (voucher_delta is not None and voucher_delta > 0) else None
        gn_s = f"{gn:.0f}" if gn is not None else "?"
        vd_s = f"{voucher_delta:.6f}" if voucher_delta is not None else "?"
        log(f"[wallet-{n}] ✅ 结算成功 settle_tx={sres.get('settle_tx', '')[:40]} "
            f"verified_turns={sres.get('verified_turns')} "
            f"G_n={gn_s}凭证={vd_s}FLOP "
            f"escrow={max_flop}全额结算(矿工85%+协议费15%) open手续费≈{open_fee:.3f} "
            f"本单净支出≈{unit_cost:.3f} 余额 {bal_before_f}->{bal_after_f} 余额差={net}")
        _h = MINER_HISTORY.setdefault(miner, {"success": 0, "fail": 0})
        _h["success"] += 1
        rec = {"wallet": n, "miner": miner, "escrow": max_flop,
               "settle_tx": sres.get("settle_tx"), "verified_turns": sres.get("verified_turns"),
               "completion_tokens": sres.get("completion_tokens"),
               "gn": gn, "voucher_delta": voucher_delta,
               "balance_before": bal_before_f, "balance_after": bal_after_f, "net_cost": net,
               "escrow_paid": escrow_val, "open_fee": open_fee, "unit_cost": unit_cost,
               "fail_attempts": fail_attempts,
               "ts": time.time()}
        if vch is not None:
            rec["vouchers"] = vch
        try:
            with RESULT_LOCK:
                prev = json.load(open(RESULT)) if os.path.exists(RESULT) else []
                if not isinstance(prev, list):
                    prev = []
                prev.append(rec)
                json.dump(prev, open(RESULT, "w"), indent=2, ensure_ascii=False)
        except Exception:
            pass
        vch_line = ""
        if vch is not None and vch.get("agent") is not None:
            vch_line = (f"\nagent vouchers: {vch['agent']}"
                        + (f" (miner_inference: {vch['miner_inference']})" if vch.get("miner_inference") is not None else ""))
        fail_line = ""
        if fail_attempts > 0:
            fail_line = f"\n前置 open 失败 {fail_attempts} 次烧手续费: ~{fail_attempts * open_fee:.3f} FLOP"
        tg_notify(f"✅ FLOP wallet-{n} 结算成功\n"
                  f"miner: {miner[:24]}...\n"
                  f"escrow: {max_flop} FLOP（全额结算：矿工 85% + 协议费 15%）\n"
                  f"open 手续费: ~{open_fee:.3f} FLOP\n"
                  f"本单净支出: ~{unit_cost:.3f} FLOP（escrow + open 手续费）\n"
                  f"settle_tx: {sres.get('settle_tx', '')}\n"
                  f"verified_turns: {sres.get('verified_turns')}\n"
                  f"G_n: {gn_s}（凭证 {vd_s} FLOP）\n"
                  f"余额: {bal_before_f} -> {bal_after_f}{vch_line}{fail_line}")
        return "settled", net
    else:
        raw = json.dumps(sres, ensure_ascii=False)[:300]
        blob = raw.lower()
        if "timeout>" in blob:
            # 矿工 settle 慢（实测 >300s 甚至几十分钟），escrow 已锁，最终会 settle 赚 voucher
            # 或 maxDuration 超时退款。不拉黑、不换矿工——settling 回查闭环（main 循环 SETTLING_CHECK_AFTER
            # 后回查 voucher 增量 + 余额，确认 settled/refunded/锁死，不再让看板「结算中」永久冻结）。
            bal_locked = check_balance(n)   # timeout 后立即查余额（escrow 已锁的基线，判 refund 用）
            log(f"[wallet-{n}] 推理结算中（timeout，escrow 已锁，等矿工 settle）: miner={miner[:20]}...")
            return "settling", {
                "ts": time.time(),
                "voucher_baseline": voucher_before,
                "bal_before": bal_before,   # wei（run_inference 入参，open 前余额）
                "bal_locked": bal_locked,   # wei，timeout 后余额（escrow 已锁）
                "escrow": escrow,           # FLOP，本次托管额
                "miner": miner,             # 回查确认结局后记 MINER_HISTORY success/fail
            }
        # 快速失败分类（12-20）：OfferNonceUsed/CapacityFull 是烧手续费失败，矿工级短冷却防反复白烧
        if "refund" in blob:
            BLACKLIST[miner] = {"reason": raw[:120], "ts": time.time()}
            log(f"[wallet-{n}] ⛔ 拉黑矿工 {miner[:20]}...（退款）: {raw[:120]}")
        if "offernonceused" in blob:
            log(f"[wallet-{n}] ⚡ OfferNonceUsed（offer 被抢，矿工 offer nonce 已死）: miner={miner[:20]}...")
            return "offer_contended", None
        if "minercapacityfullyreserved" in blob:
            log(f"[wallet-{n}] ⚡ MinerCapacityFullyReserved（矿工容量满）: miner={miner[:20]}...")
            return "capacity_full", None
        if "cooperative settlement" in blob or "reconciliation" in blob:
            # 协作结算结果未知（cooperative settlement outcome unknown / RECONCILIATION_UNKNOWN）：
            # 官方依据（flop-labs/network #1608/#2317/#151/#166/#3084）——这是「结算结果未知」，不是「escrow burned」。
            # 真相：根因是公共 RPC 延迟 → 矿工 settle 时 attestation 新鲜窗口过期（AttestationStale），
            # cooperative_settlement 报 RECONCILIATION_UNKNOWN；结局是 refund（escrow 到期全额退回，只损手续费，
            # 官方 #2317 原文 "Escrows always refund at expiry - no funds at risk"）或延迟 settle（+2~30min 后 Settled 赚 voucher）。
            # 同一矿工其他时段能正常 settle（#3084），非坏矿工。官方 #1608 维护者：「看到 RECONCILIATION_UNKNOWN
            # 应读 finalized 区块再决定」，不当场判失败/拉黑。
            # 正确处理 = 复用 settling 回查闭环，45min 后按 voucher 增量/余额回升确认 settled/refunded/锁死，
            # 结局确认后才记 MINER_HISTORY；仅「锁死且 voucher=0」才 TG 通知需 reclaim。
            bal_locked = check_balance(n)
            log(f"[wallet-{n}] 结算结果未知（cooperative settlement unknown，escrow 待 settle/refund）: miner={miner[:20]}...")
            return "settling", {
                "ts": time.time(),
                "voucher_baseline": voucher_before,
                "bal_before": bal_before,
                "bal_locked": bal_locked,
                "escrow": escrow,
                "miner": miner,
            }
        if "offer open outcome unknown" in blob or "reconcile this channel" in blob:
            # offer open 结果未知（open tx 已发出但未等到链上确认，finality 前不可判）：
            # 手续费大概率已烧（fee 照付）、escrow 可能锁也可能没锁、channel 可能建也可能没建。
            # 官方语义 "reconcile at finality"——不立即重试（防双 escrow 锁/双烧手续费），
            # 也不转 settling（大概率纯手续费蒸发）。矿工短冷却 + 停止本轮，下一轮余额已反映真实结果。
            log(f"[wallet-{n}] ⚠️ offer open 结果未知（reconcile at finality，暂停本轮防白烧）: miner={miner[:20]}...")
            return "open_unknown", None
        log(f"[wallet-{n}] 推理失败: {raw}")
        return "failed", None


def min_infer_bal_dynamic():
    """动态推理门槛（12-20 根治空转饿死）：能开通道的最低余额 = cur_fee_margin + 0.6。
    0.6 = 0.5(escrow 钳制最低) + 0.1(reclaim gas 余量)。固定 MIN_INFER_BAL=0.9 在 fee 100x 时
    严重偏低——cur_fee_margin 封顶 1.25，余额 1.67 的钱包被 0.9 放行进调度，但预算
    =1.67-1.25=0.42 < 0.45 floor，确定性「无可用候选」空转；且每 tick 只启动 1 个钱包，
    空转钱包在 WALLETS 顺序里占死名额，饿死排在后面余额充足的新钱包（12-20 实测
    wallet-22/30/31 提交 0 次 vs 老钱包空转 75 次）。"""
    return cur_fee_margin + 0.6


def current_max_parallel():
    """高 fee 拥堵期动态降并行度（12-21 grok 建议）：fee >90x 时 3→1。
    高 fee 时每单手续费 ~1.2 FLOP，3 并发撞竞态/容量满白烧的概率更高，降到 1 减少白烧；
    fee 回落自动恢复 3。failing 退避（600s）已存在，这是并发维度的额外收紧。"""
    if cur_fee_mult is not None and cur_fee_mult > 90:
        return 1
    return MAX_PARALLEL_SESSIONS


def fee_halted():
    """高 fee 硬停（12-24 P0）：fee>=FEE_HALT_THRESHOLD 时完全停止启动新 session。
    单轮 voucher=G_n×2e-8≈0.0024 FLOP，open fee≈1.2 FLOP（100x 天花板），正期望为负。
    降频（600s 退避+并发 3→1）只是少亏，硬停才是止损。settling 回查/领水/看板照跑。"""
    return cur_fee_mult is not None and cur_fee_mult > FEE_HALT_THRESHOLD


def current_cooldown():
    """结算冷却动态（12-21 grok 建议）：按本地矿工历史成功率调冷却。
    成功率 >=0.5 → 15min（吞吐优先）；<0.3 → 45min（降频防白烧）；中间/样本<5 → 30min 默认。
    用 MINER_HISTORY 累计成功率（样本充足后更平滑）。"""
    tot_s = sum(h.get("success", 0) for h in MINER_HISTORY.values())
    tot_f = sum(h.get("fail", 0) for h in MINER_HISTORY.values())
    n = tot_s + tot_f
    if n < 5:
        return COOLDOWN_RUN
    rate = tot_s / n
    if rate >= 0.5:
        return 900      # 15min，成功率高缩短冷却堆吞吐
    if rate < 0.3:
        return 2700     # 45min，成功率低拉长冷却降频
    return COOLDOWN_RUN  # 30min 默认


def run_inference_retry(n, miners, bal_wei, max_tries=4, first_run=True):
    """选候选矿工依次试。返回 ("settled", net) / ("settling", None) / ("failed", None)。
    settled→成功；settling(timeout锁escrow)→停止等自然settle；failed(容量满)→换矿工试尽。
    """
    global cur_fee_margin, cur_fee_mult, cur_open_fee, _last_fee_fetch
    bal_flop = bal_wei / FLOP_UNIT
    # 决策前实时查 fee（60s 节流）：慢采样 300s 太粗，fee 分钟级波动会让预算按旧值放行、执行时烧钱锁死。
    # fee 门控已删（12-21）：fee 是日级双峰——高 fee 日整天贴 100x（12-16/19/21 实测 >=90x 占比 95%+），
    # 低 fee 日整天 50x 以下（12-17 中位 52.5x，31.7% 时间 <35x），分钟/小时级「等回落」退避无效。
    # 薄钱包在 fee 100x 下由调度入口 min_infer_bal_dynamic() 按余额自然挡（等 refill 领水补厚），
    # 不再按 fee 数字挂机死等。厚钱包（余额>=FIRST_RUN_STRICT_BAL）本就不按 fee 门控（12-19 拍板）。
    now = time.time()
    if now - _last_fee_fetch >= FEE_REFRESH_INTERVAL:
        _mult, _fee = fetch_fee_multiplier()
        _last_fee_fetch = now
        if _fee is not None:
            cur_fee_margin = min(FEE_MARGIN_MAX, max(FEE_MARGIN_MIN, _fee * FEE_VOLATILITY_BUFFER))
            cur_fee_mult = _mult
            cur_open_fee = _fee   # 精确 open 手续费预估（无 buffer），拆账用
    # 厚钱包（余额>=FIRST_RUN_STRICT_BAL）不按 fee 数字门控（12-19 拍板）：长 prompt 下 fee 高只是
    # 「贵几倍买 voucher」，不是「烧手续费换尘埃」——settle 尘埃的根因是 8 token 极小计算量（12-18 长 prompt
    # 已修），非 fee 高。厚钱包交给 pick_miner_candidates 用实时 settle_rate 判下单：牌上有 sr>=0.5 好矿工
    # 就点，没有才空转。薄钱包(<1.5)由调度入口 min_infer_bal_dynamic() 按余额自然挡，不再按 fee 数字挂机。
    # 下单前实时刷新候选池（12-19）：慢采样 300s 缓存 73% offer 已失效（被抢/下架/调价），
    # 用实时 offer 重新交叉目录选矿、minEscrow 对齐实时价，消除 "no live signed offer matches"。
    _fresh = fetch_fresh_miners()
    if _fresh:
        miners = _fresh
    candidates = pick_miner_candidates(miners, bal_flop, limit=max_tries, first_run=first_run,
                                       seed=wallet_addr(n))
    if not candidates:
        log(f"[wallet-{n}] 无可用候选矿工（预算 {bal_flop - cur_fee_margin:.4f} FLOP 内）")
        return "failed", None
    fail_attempts = 0   # 本轮 open 失败次数（烧手续费、escrow 未锁），结算汇报拆账用（12-24）
    for miner in candidates:
        m_addr, m_esc, m_sr, m_settled, m_model, m_ep = miner
        log(f"[wallet-{n}] 选矿工: {m_addr[:20]}... model={m_model} minEscrow={m_esc} "
            f"settle_rate={m_sr:.3f} settled={m_settled}")
        status, net = run_inference(n, m_addr, m_esc, m_ep, bal_wei, m_model, fail_attempts=fail_attempts)
        if status == "settled":
            return "settled", net
        if status == "settling":
            # escrow 已锁等矿工 settle，不换矿工不重试，本轮结束（透传 settling 回查基线到 main 收割分支）
            return "settling", net
        if status in ("failed", "offer_contended", "capacity_full", "open_unknown"):
            # open 失败（结果未知/offer 被抢/容量满/open 结果未知）：open tx 上链烧手续费、escrow 未锁，记一次失败损耗
            fail_attempts += 1
        if status == "offer_contended":
            # offer nonce 已死：矿工短冷却，避免下一轮从陈旧快照立刻重选同一个白烧手续费
            MINER_COOLDOWN[m_addr] = {"until": time.time() + OFFER_CONTEND_COOLDOWN, "reason": "offer_contended"}
        elif status == "capacity_full":
            # 容量满：矿工短冷却（15 分钟），反复撞同一容量满矿工只白烧手续费
            MINER_COOLDOWN[m_addr] = {"until": time.time() + CAPACITY_FULL_COOLDOWN, "reason": "capacity_full"}
        elif status == "open_unknown":
            # open tx 结果未知：矿工短冷却 + 停止本轮（不换矿工重试），防双 escrow 锁/双烧手续费，
            # 等 finality 后下一轮 main 循环按余额判真（escrow 锁了则余额少、纯手续费则只少手续费）
            MINER_COOLDOWN[m_addr] = {"until": time.time() + OPEN_UNKNOWN_COOLDOWN, "reason": "open_unknown"}
            return "failed", None
        # failed / settled_no_voucher / offer_contended / capacity_full：换下一个矿工，重查余额（open 手续费可能消耗），不足 0.5 停止
        b = check_balance(n)
        if b is None or b / FLOP_UNIT < min_infer_bal_dynamic():
            log(f"[wallet-{n}] 余额低于动态门槛 {min_infer_bal_dynamic():.3f}，停止重试（等 refill 回血）")
            return "failed", None
        bal_wei = b
    return "failed", None


def run_multiturn_entry(n, miners, bal_wei, turns=MULTITURN_TURNS):
    """多轮调度入口（12-24 P2，开关默认关）：选矿 top1 → subprocess 调 flop_multiturn.js。
    返回 (status, net)，与 run_inference_retry 同签名（settled/failed/settling）。

    多轮 = 同通道累积上下文 G_n，凭证 10-30x 放大（单轮 0.0024 死路）。仅 MULTITURN_ENABLED 且
    fee<=MULTITURN_MAX_FEE 时由主循环调度。注意：多轮 SDK 走 wss 直连（不走 proxychains），
    反女巫 IP 隔离待实测验证；端到端 settle 待 fee 回落跑通后再开开关。
    """
    bal_flop = bal_wei / FLOP_UNIT
    cands = pick_miner_candidates(miners, bal_flop, limit=1, first_run=False, seed=wallet_addr(n))
    if not cands:
        log(f"[wallet-{n}] 多轮：无可用候选矿工")
        return "failed", None
    m_addr, m_esc, m_sr, m_settled, m_model, m_ep = cands[0]
    log(f"[wallet-{n}] 多轮推理: miner={m_addr[:20]}... sr={m_sr:.3f} turns={turns}")
    pw = open(f"{BASE}/wallet-{n}/.passwd").read().strip()
    env = dict(os.environ)
    env["FLOP_KEY_PASSWORD"] = pw
    env["NODE_PATH"] = MULTITURN_NODE_PATH
    env["PATH"] = f"{NODE_BIN}:{env.get('PATH', '')}"
    cmd = [MULTITURN_NODE, MULTITURN_SCRIPT, m_addr, m_ep, f"{BASE}/wallet-{n}/wallet.json", str(turns)]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=1200, env=env)
    except subprocess.TimeoutExpired:
        log(f"[wallet-{n}] 多轮超时（>1200s），返回 failed")
        return "failed", None
    out = (r.stdout or "") + "\n" + (r.stderr or "")
    if "完成" in out or "结算报告" in out:
        log(f"[wallet-{n}] 多轮结算完成")
        return "settled", None
    # 提取失败原因（最后一行 error 信息）
    tail = out.strip().splitlines()[-1] if out.strip() else ""
    log(f"[wallet-{n}] 多轮失败: {tail[:200]}")
    return "failed", None


def main():
    global cur_fee_margin, cur_fee_mult, cur_open_fee
    addrs = {n: wallet_addr(n) for n in WALLETS}
    log(f"=== 启动 FLOP 多钱包监督器（{len(WALLETS)} 钱包 × 各自住宅 IP）===")
    log(f"CLI={FLOP} indexer={INDEXER} 模型={MODEL}")
    for n in WALLETS:
        log(f"  wallet-{n}: {addrs[n]} -> {IPS[n][0]}:{IPS[n][1]}")

    st = load_state()
    last_slow = 0.0
    relay_was_ok = st.get("relay_was_ok", None)
    rate_was_ok = st.get("rate_was_ok", None)
    last_faucet_notify = st.get("last_faucet_notify", 0)
    last_recover_notify = st.get("last_recover_notify", 0)
    # per-wallet 状态
    last_bal_check = {n: 0.0 for n in WALLETS}
    bal = {n: None for n in WALLETS}          # 余额 wei
    last_settle = {n: 0.0 for n in WALLETS}
    faucet_cd_until = {n: 0.0 for n in WALLETS}  # 地址/IP 冷却到期时间
    faucet_backoff_until = {n: 0.0 for n in WALLETS}  # 503 busy 退避到期时间
    infer_backoff_until = {n: 0.0 for n in WALLETS}  # 推理快速失败后退避（容量满等慢采样刷新矿工池）
    settling = {}  # {wallet_n: {"ts", "voucher_baseline", "bal_before", "bal_locked", "escrow"}} 回查队列
    in_faucet_window = False
    faucet_window_attempts = 0
    # 已结算首笔的钱包（累计 voucher>0）跳过严格选矿门槛，只对真首笔（voucher=0）严格
    has_settled = {n: False for n in WALLETS}
    for k, v in st.get("has_settled", {}).items():
        try:
            has_settled[int(k)] = bool(v)
        except Exception:
            pass
    # 补历史遗留：refill state 里 last_voucher>0 的钱包视为已结算（如已结算但余额 0.7~1.5 的钱包）
    try:
        _rstate = json.load(open(f"{BASE}/flop_refill_daemon_state.json"))
        for _k, _v in _rstate.get("wallets", {}).items():
            try:
                if float(_v.get("last_voucher", 0) or 0) > 0:
                    has_settled[int(_k)] = True
            except Exception:
                pass
    except Exception:
        pass
    if any(has_settled.values()):
        log(f"已结算首笔钱包（voucher>0，跳过严格门槛）：{[n for n, v in has_settled.items() if v]}")
    for k, v in st.get("last_settle", {}).items():
        try:
            last_settle[int(k)] = float(v)
        except Exception:
            pass
    for k, v in st.get("settling", {}).items():
        try:
            settling[int(k)] = v
        except Exception:
            pass
    if settling:
        log(f"恢复 settling 回查队列 {len(settling)} 个钱包")
    for k, v in st.get("faucet_cd_until", {}).items():
        try:
            faucet_cd_until[int(k)] = float(v)
        except Exception:
            pass
    for k, v in st.get("faucet_backoff_until", {}).items():
        try:
            faucet_backoff_until[int(k)] = float(v)
        except Exception:
            pass
    for addr, info in st.get("blacklist", {}).items():
        BLACKLIST[addr] = info
    if BLACKLIST:
        log(f"加载矿工黑名单 {len(BLACKLIST)} 个")
    for addr, info in st.get("miner_history", {}).items():
        MINER_HISTORY[addr] = info
    for addr, info in st.get("miner_cooldown", {}).items():
        if info.get("until", 0) > time.time():
            MINER_COOLDOWN[addr] = info
    if MINER_COOLDOWN:
        log(f"加载矿工短冷却 {len(MINER_COOLDOWN)} 个")
    miners_cache = []
    # 并行推理：线程池 + in-flight 跟踪（每钱包最多 1 个，错峰启动，不同钱包各自住宅 IP）
    executor = ThreadPoolExecutor(max_workers=MAX_PARALLEL_SESSIONS)
    active = {}            # {wallet_n: Future} 正在跑的推理任务
    last_session_start = 0.0  # 上次 session 启动时间戳（错峰下限）

    # 首次查动态 fee（+ 慢采样基线）
    _mult, _fee = fetch_fee_multiplier()
    if _fee is not None:
        cur_fee_margin = min(FEE_MARGIN_MAX, max(FEE_MARGIN_MIN, _fee * FEE_VOLATILITY_BUFFER))
        cur_fee_mult = _mult
        cur_open_fee = _fee   # 精确 open 手续费预估（无 buffer），拆账用
        log(f"动态手续费: fee={_mult:.1f}x → FEE_MARGIN={cur_fee_margin:.3f}")
    else:
        cur_fee_margin = FEE_MARGIN
        log(f"动态手续费查询失败，回退静态 FEE_MARGIN={FEE_MARGIN}")

    # 首次慢采样作基线（不报恢复，避免启动误报）
    miners_cache = fetch_miners_with_offers()
    relay_cache = check_relay()
    if relay_was_ok is None:
        relay_was_ok = relay_cache is not None and relay_cache > 0
    if rate_was_ok is None:
        rate_was_ok = bool(miners_cache) and \
            max((m[2] for m in miners_cache), default=0.0) >= SETTLE_RATE_RECOVER
    last_slow = time.time()
    best_rate = max((m[2] for m in miners_cache), default=0.0)
    log(f"首次基线: 矿工 {len(miners_cache)} 个, best_settle_rate={best_rate:.4f}, "
        f"relay_ok={relay_was_ok}, rate_ok={rate_was_ok}（不通知）")

    # 启动即查一轮余额（掌握 12 钱包现状）
    for n in WALLETS:
        b = check_balance(n)
        bal[n] = b
        last_bal_check[n] = time.time()
        if b is not None:
            log(f"[wallet-{n}] 余额={b / FLOP_UNIT:.4f} FLOP")
        time.sleep(2)

    while True:
        now = time.time()

        # —— 慢采样（独立于 pg，保证恢复监控不被队列满短路）——
        if now - last_slow >= SLOW_INTERVAL:
            miners_cache = fetch_miners_with_offers()
            relay_cache = check_relay()
            last_slow = now
            # 慢采样顺带刷新动态手续费（带波动缓冲 + 落日志，此前静默刷新无法追踪 fee 波动）
            _mult, _fee = fetch_fee_multiplier()
            if _fee is not None:
                cur_fee_margin = min(FEE_MARGIN_MAX, max(FEE_MARGIN_MIN, _fee * FEE_VOLATILITY_BUFFER))
                cur_open_fee = _fee   # 精确 open 手续费预估（无 buffer），拆账用
                if _mult != cur_fee_mult:
                    cur_fee_mult = _mult
                    log(f"慢采样手续费: fee={_mult:.1f}x → FEE_MARGIN={cur_fee_margin:.3f}")
            if miners_cache:
                best_rate = max(m[2] for m in miners_cache)
                good_n = sum(1 for m in miners_cache if m[2] >= SETTLE_RATE_RECOVER)
                log(f"慢采样: 矿工 {len(miners_cache)} 个 | best_settle_rate={best_rate:.4f} "
                    f"(good>={SETTLE_RATE_RECOVER}:{good_n}) | "
                    f"relay={'非空(' + str(relay_cache) + ')' if relay_cache else ('空' if relay_cache == 0 else '?')}")
            else:
                log(f"慢采样: 无有 offer 矿工 | relay={relay_cache}")

        # —— 恢复监控（relay / settle_rate 边沿检测）——
        relay_ok = relay_cache is not None and relay_cache > 0
        rate_ok = bool(miners_cache) and max((m[2] for m in miners_cache), default=0.0) >= SETTLE_RATE_RECOVER
        recover_msgs = []
        if relay_ok and not relay_was_ok:
            recover_msgs.append(f"🔧 矿工 relay 目录恢复（{relay_cache} 个路由）")
        if rate_ok and not rate_was_ok:
            recover_msgs.append(f"📈 好矿工恢复：settle_rate={max(m[2] for m in miners_cache):.3f}")
        if recover_msgs and now - last_recover_notify > NOTIFY_RECOVER_COOLDOWN:
            tg_notify("✅ FLOP 矿工侧 acknowledge 恢复\n\n" + "\n".join(recover_msgs))
            last_recover_notify = now
            log(f"✅ 已推恢复通知: {recover_msgs}")
        relay_was_ok = relay_ok
        rate_was_ok = rate_ok

        # —— 真空窗领水已下线（12-24 P0）：官方改异步大队列后 pg 长期 >25，try_faucet 是死代码。
        # 领水只靠 flop-refill + flop-chatstarter 两个独立进程（各自住宅 IP + 判据）。

        # —— 常规：每钱包余额查询（BALANCE_INTERVAL，in-flight 钱包跳过）——
        for n in WALLETS:
            if n in active:
                continue   # in-flight 钱包推理在改余额，读了也是旧值
            if now - last_bal_check[n] >= BALANCE_INTERVAL:
                b = check_balance(n)
                if b is not None:
                    bal[n] = b
                    log(f"[wallet-{n}] 余额={b / FLOP_UNIT:.4f} FLOP")
                last_bal_check[n] = now

        # —— 推理（并行）：收割完成的 session + 错峰启动新 session ——
        # 收割：完成的 future 取结果、更新状态
        for n in [k for k in active if active[k].done()]:
            f = active.pop(n)
            try:
                status, net = f.result()
            except Exception as ex:
                log(f"[wallet-{n}] 推理线程异常: {ex}")
                status = "failed"
            if status == "settled":
                last_settle[n] = now
                has_settled[n] = True
                log(f"[wallet-{n}] ✅ 结算完成（并行），进入 {COOLDOWN_RUN}s 冷却")
            elif status == "settling":
                # net 是 settling 回查基线 {ts, voucher_baseline, bal_before, bal_locked, escrow}
                if isinstance(net, dict):
                    settling[n] = net
                    log(f"[wallet-{n}] 推理结算中（timeout escrow 锁，等矿工 settle），{SETTLING_CHECK_AFTER}s 后回查")
                else:
                    log(f"[wallet-{n}] 推理结算中（timeout escrow 锁，等矿工 settle）")
            else:
                # fee 拥堵期降频（12-20）：fee>90x 时失败重试间隔 30s→10min，避免在最高手续费档反复撞竞态/容量白烧
                if cur_fee_mult is not None and cur_fee_mult > 90:
                    infer_backoff_until[n] = now + FEE_CONGESTION_FAIL_BACKOFF
                    log(f"[wallet-{n}] 推理失败，fee={cur_fee_mult:.1f}x>90x 拥堵降频退避 {FEE_CONGESTION_FAIL_BACKOFF}s")
                else:
                    infer_backoff_until[n] = now + INFER_FAIL_BACKOFF
                    log(f"[wallet-{n}] 推理失败，退避 {INFER_FAIL_BACKOFF}s 等慢采样刷新")
            bal[n] = None   # 花掉钱/锁 escrow/烧手续费，强制下轮重查真实余额

        # —— settling 回查（timeout 锁 escrow 后，maxDuration ~40min 内必有结局）——
        for n in [k for k in settling if now - settling[k].get("ts", 0) >= SETTLING_CHECK_AFTER]:
            info = settling.pop(n)
            addr = wallet_addr(n)
            bal_before = info.get("bal_before")
            bal_locked = info.get("bal_locked")
            baseline = info.get("voucher_baseline")

            # 假 settling：escrow 未锁（open 阶段 timeout 未上链，余额没扣 escrow），清标记让钱包回正常循环
            if bal_locked is not None and bal_before is not None \
                    and bal_locked >= bal_before - 0.1 * FLOP_UNIT:
                log(f"[wallet-{n}] settling 回查：escrow 未锁（open 阶段 timeout 未上链），清标记")
                continue

            vch = fetch_vouchers(addr)
            voucher_now = vch.get("agent") if vch else None
            delta = None
            if baseline is not None and voucher_now is not None:
                try:
                    delta = float(voucher_now) - float(baseline)
                except Exception:
                    delta = None

            # 三态：settled（voucher 增）/ refunded（余额回升 escrow）/ 锁死（都不动）
            if delta is not None and delta > 0:
                last_settle[n] = now
                has_settled[n] = True
                _m = info.get("miner")
                if _m:
                    _h = MINER_HISTORY.setdefault(_m, {"success": 0, "fail": 0})
                    _h["success"] += 1
                log(f"[wallet-{n}] ✅ 结算成功（timeout 后矿工 settle 确认，voucher 增量={delta:.6f}）")
                tg_notify(f"✅ FLOP wallet-{n} 结算成功（timeout 后矿工 settle）\n"
                          f"voucher 增量: {delta:.6f}（此前 CLI timeout 显示结算中）")
                continue

            bal_now = check_balance(n)
            if bal_locked is not None and bal_now is not None \
                    and bal_now > bal_locked + 0.3 * FLOP_UNIT:
                log(f"[wallet-{n}] 推理结算退款（timeout refund，escrow 退回 "
                    f"{bal_locked / FLOP_UNIT:.4f}->{bal_now / FLOP_UNIT:.4f}）")
                continue

            # 余额≈locked（不回升）：delta 明确 <=0 = 锁死；否则（查询失败/delta 无法算）重挂
            if delta is not None and delta <= 0 and bal_locked is not None:
                _m = info.get("miner")
                if _m:
                    _h = MINER_HISTORY.setdefault(_m, {"success": 0, "fail": 0})
                    _h["fail"] += 1
                log(f"[wallet-{n}] ⛔ 结算超时未确认（escrow 锁死，需 reclaim）: "
                    f"voucher 增量={delta:.6f}，余额 {bal_locked / FLOP_UNIT:.4f} 未回升")
                tg_notify(f"⛔ FLOP wallet-{n} 结算超时未确认，escrow 锁死需 reclaim\n"
                          f"矿工未 settle（voucher 增量 {delta:.6f} <= 0）也未退款，channel 停在 Open 过 deadline")
                continue

            # 查询失败 / voucher baseline 缺失无法判增量：重挂（防无限，最多 SETTLING_MAX_RECHECK 次）
            rechk = int(info.get("recheck", 0)) + 1
            if rechk >= SETTLING_MAX_RECHECK:
                log(f"[wallet-{n}] settling 回查 {rechk} 次仍无法确认（查询失败），清标记降级（人工核实）")
                continue
            info["recheck"] = rechk
            info["ts"] = now
            settling[n] = info
            log(f"[wallet-{n}] settling 回查未确认（第 {rechk} 次），重挂下轮")

        # 启动：in-flight < 动态上限 且 距上次启动 >= SESSION_START_GAP 时，最多启动 1 个（错峰）
        # fee 硬停（12-24 P0）：fee>=90x 完全不启动新 session，止损（settling 回查/领水/看板照跑）
        if not fee_halted() and len(active) < current_max_parallel() and now - last_session_start >= SESSION_START_GAP:
            for n in WALLETS:
                if n in active or now < infer_backoff_until[n]:
                    continue
                if bal[n] is not None and bal[n] / FLOP_UNIT >= min_infer_bal_dynamic() \
                        and now - last_settle[n] >= current_cooldown():
                    sgate_ok, sgate_reason = spend_gate(full_balance(n))
                    if not sgate_ok:
                        log(f"[wallet-{n}] 花费门拦下: {sgate_reason}")
                        continue
                    # P2 多轮分支（12-24，开关默认关）：MULTITURN_ENABLED 且 fee<=50 走多轮，否则单轮
                    if MULTITURN_ENABLED and cur_fee_mult is not None and cur_fee_mult <= MULTITURN_MAX_FEE:
                        active[n] = executor.submit(run_multiturn_entry, n, miners_cache, bal[n])
                        log(f"[wallet-{n}] 提交多轮推理任务（in-flight={len(active)}/{MAX_PARALLEL_SESSIONS}）")
                    else:
                        active[n] = executor.submit(run_inference_retry, n, miners_cache, bal[n],
                                                    first_run=not has_settled.get(n, False))
                    last_session_start = now
                    log(f"[wallet-{n}] 提交推理任务（并行 in-flight={len(active)}/{MAX_PARALLEL_SESSIONS}）")
                    break   # 每 tick 只启动 1 个，错峰

        save_state({
            "relay_was_ok": relay_was_ok,
            "rate_was_ok": rate_was_ok,
            "last_faucet_notify": last_faucet_notify,
            "last_recover_notify": last_recover_notify,
            "faucet_cd_until": {str(k): v for k, v in faucet_cd_until.items()},
            "faucet_backoff_until": {str(k): v for k, v in faucet_backoff_until.items()},
            "last_settle": {str(k): v for k, v in last_settle.items()},
            "settling": {str(k): v for k, v in settling.items()},
            "has_settled": {str(k): v for k, v in has_settled.items()},
            "blacklist": BLACKLIST,
            "miner_history": MINER_HISTORY,
            "miner_cooldown": MINER_COOLDOWN,
        })

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
