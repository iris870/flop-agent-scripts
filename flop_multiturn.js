#!/usr/bin/env node
/**
 * FLOP 多轮推理客户端（LongSession）—— 同通道多轮累积 G_n，放大凭证。
 *
 * 原理：凭证 = min(escrow, G_n × 2e-8)，G_n = gn_per_token × (输入+输出 token)。
 * 单轮 session run 只有一轮，凭证上限 ~0.0024 FLOP；多轮同通道累积上下文，
 * 每轮重新计量全上下文，G_n 累加，凭证 10-30x。
 *
 * 用法：
 *   FLOP_KEY_PASSWORD=<pw> NODE_PATH=<sdk node_modules> node22 flop_multiturn.js \
 *     <miner> <endpoint> <keystore.json> <turns>
 *
 * 依赖：@flop-labs/sdk 0.13.0（LongSession 未暴露给 CLI，这里直接调 SDK）。
 */
'use strict';

const { FlopClient, computeChannel: cc, flopToRaw, formatFlop } = require('@flop-labs/sdk');
const { Keyring } = require('@polkadot/keyring');
const { cryptoWaitReady } = require('@polkadot/util-crypto');
const fs = require('fs');

const RPC = 'wss://testnet.flop.network';
const GATEWAY = 'https://gateway.testnet.flop.network';
const INDEXER = 'https://mailbox.testnet.flop.network';
const GENESIS = '0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800';
const MODEL_SLUG = 'qwen/qwen3-14b';

const [MINER, ENDPOINT, KEYSTORE, TURNS_STR] = process.argv.slice(2);
const TURNS = parseInt(TURNS_STR || '8', 10);
if (!MINER || !ENDPOINT || !KEYSTORE) {
  console.error('用法: flop_multiturn.js <miner> <endpoint> <keystore.json> <turns>');
  process.exit(2);
}

function flop(s) {
  const [whole, frac = ''] = s.split('.');
  return BigInt(whole) * 10n ** 18n + BigInt(frac.padEnd(18, '0'));
}

async function loadKeystore(p) {
  const pw = process.env.FLOP_KEY_PASSWORD;
  if (!pw) throw new Error('FLOP_KEY_PASSWORD 未设置');
  const json = JSON.parse(fs.readFileSync(p, 'utf8'));
  await cryptoWaitReady();
  const kr = new Keyring({ type: json.encoding?.content?.[1] ?? 'sr25519', ss58Format: 42 });
  const pair = kr.addFromJson(json);
  pair.decodePkcs8(pw);
  return pair;
}

// 长文档（中文，token 密度高）+ 多轮追问，最大化累积 G_n
const DOC = `自回归大语言模型的推理服务是一个显存带宽受限（memory-bound）的计算过程。在解码阶段，模型每生成一个 token 都需要将全部权重从显存读取一次，因此单 token 的生成时间下限近似等于权重大小除以显存带宽，而非由峰值算力决定。以 32B 参数、FP8 量化（权重约 32GB）的模型为例，在显存带宽 1935 GB/s 的 A100 上，理论上限约为 60 token/s，而实际受 kernel 效率影响通常只有 40 到 50 token/s。
权重量化是压缩模型体积、缓解带宽瓶颈的主要手段。INT8 与 FP8 量化将每个权重从 16 位压缩到 8 位，内存占用减半，理论吞吐翻倍。但量化会引入舍入误差：FP8 采用浮点表示，包含 4 位指数与 3 位尾数，相比 INT8 具有更宽的动态范围，对激活值中的异常值更鲁棒，因此成为 Hopper 与 Blackwell 架构的原生支持格式。
并非所有硬件都原生支持 FP8 张量核。Ampere 架构的 A100 与 Ada 架构的 RTX 40 系列缺乏原生 FP8 GEMM kernel，只能通过 Marlin 等解量化方案在 BF16 精度下逐层反量化后再计算。这一过程使每步解码都多出一道反量化开销，实测会让 compute-heavy 负载的吞吐显著下降，甚至抵消权重量化带来的带宽收益。
批处理能够在吞吐与延迟之间取得平衡：将并发请求的预填充阶段合并为矩阵乘法以充分利用张量核；解码阶段则受带宽限制，并发请求共享带宽、各自的延迟随并发数线性摊薄。因此合理的并发数取决于单会话延迟预算与总吞吐目标的折中。
在生产实践中，KV cache 的显存占用常成为隐藏瓶颈：长上下文请求的 KV 缓存随序列长度线性增长，若不设上限会迅速挤占权重所需显存。通过限制最大序列长度、启用前缀缓存与量化 KV cache，可在长上下文服务场景下显著提升并发能力。`;

const FOLLOWUPS = [
  '请先用 3 段话概括上文的核心内容，每段不少于 80 字。',
  '结合上文，详细分析 FP8 与 INT8 量化各自的优劣，以及各自的适用场景，不少于 200 字。',
  '基于上文，论述为什么显存带宽比峰值算力更关键，并举两个具体算例说明，不少于 200 字。',
  '根据上文，说明 KV cache 为何成为长上下文服务的瓶颈，以及三种缓解手段各自的效果与代价，不少于 200 字。',
  '综合上文，给出一份"生产环境大模型推理服务选型清单"，至少 8 条，每条说明理由。',
  '针对上文提到的批处理策略，分析并发数与延迟、吞吐的定量关系，并给出调优建议，不少于 150 字。',
  '请指出上文论述中可能存在的局限或未覆盖的场景，并补充说明，不少于 150 字。',
  '最后，用一段话总结全文主旨，并对"量化+带宽+批处理"三者如何协同给出你的专业判断。',
];

async function main() {
  const pair = await loadKeystore(KEYSTORE);
  console.log(`[多轮] 钱包 ${pair.address} 矿工 ${MINER.slice(0, 20)}... 轮数 ${TURNS}`);
  const client = await FlopClient.createWithKeypair(RPC, pair, { expectedGenesisHash: GENESIS });
  const submitter = new cc.FlopChainSubmitter(client.api, client.signer, true);
  const journalDir = `/root/workspace/flop-testnet/journal-${pair.address.slice(0, 8)}`;
  const journal = new cc.FileSpendJournal(journalDir, client.api.genesisHash.toHex(), submitter.payer);

  // gateway catalog 当前拥堵（60s+ 超时），手动构造 qwen3-14b 注册信息（链上 modelRegistry 常量），
  // 只含指定矿工的 price_source，绕过 fetchCatalog 对 gateway 的实时依赖。
  const entry = {
    id: MODEL_SLUG,
    context_length: 40960,
    supported_parameters: ['max_tokens'],
    top_provider: { max_completion_tokens: 40960 },
    'x-flop': {
      registry_model: 'Qwen/Qwen3-14B',
      registry_version: '1',
      model_hash: '0x4f8fcb1427199f8eaeaab751b6df123366a5792d021a695223c2c78e9e2634ce',
      precision: 2,
      decode_policy_hash: '0x8fa45b84c476af71bf13884ee695be58b822ae06dd2ab62a34fcab5809570c05',
      backend_model_name: 'Qwen/Qwen3-14B',
      serving_profile: { max_model_len: 40960, tool_parser: 'hermes' },
      fixed_sampling: { temperature: 0.7, top_p: 0.95, top_k: 40 },
      price_sources: [{ miner_address: MINER, gn_per_prompt_token: '30', gn_per_completion_token: '30' }],
    },
  };
  const model = cc.directModelFromCatalog(entry, MINER);
  const identity = model.identity;
  // 查链上 measuredRoot（assertModelIdentity 硬要求，缺失会 undefined.length 崩）
  const PRECISIONS = ['FP32', 'FP16', 'BF16', 'INT8', 'INT4', 'Mixed'];
  const head = await client.api.rpc.chain.getFinalizedHead();
  const at = await client.api.at(head);
  const raw = await at.query.modelRegistry.measuredRoots(identity.modelHash, PRECISIONS[identity.precision]);
  const measuredRoot = raw?.isSome ? raw.unwrap().toU8a(true) : null;
  if (!measuredRoot) throw new Error(`模型 ${MODEL_SLUG} 无 finalized measured root`);
  identity.measuredRoot = measuredRoot;
  console.log(`[多轮] 模型 ${MODEL_SLUG} identity 就绪，precision=${identity.precision}`);

  const worst = (env) => cc.worstCaseTurnGn(model.price, model.contextLength, env);
  const cfg = {
    api: client.api,
    submitter,
    journal,
    miner: MINER,
    endpoint: ENDPOINT,
    modelIdentity: identity,
    indexerUrl: INDEXER,
    windowSeconds: 1800,
    maxLockSeconds: 3600,
    maxChannelPlanck: flop('1.5'),
    topUpPlanck: flop('1.0'),
    budgetPlanck: flop('3.0'),
    maxTurns: 32,
    worstCaseTurnGn: worst,
    turnTimeoutSeconds: 600,
    walletEvidence: true,
    // fee 100x 拥堵时 SDK 默认 ceiling 拒绝开通道；测试期提 150x 放行（机制验证用），
    // 正式版应在 fee<50x 时跑（open fee ~0.6 FLOP 才划算）。
    maxFeeMultiplierRaw: 150n * 10n ** 18n,
  };

  console.log('[多轮] 打开 LongSession（escrow 上限 1.5 FLOP，预算 3.0 FLOP）...');
  const session = await cc.LongSession.open(cfg);
  console.log('[多轮] 通道已开，开始多轮推理');

  const messages = [];
  for (let i = 0; i < TURNS; i++) {
    const userContent = i === 0
      ? `你是资深的大模型推理系统工程师。请阅读下面的技术文档并完成我指定的任务。\n\n【技术文档】\n${DOC}\n\n【本轮任务】${FOLLOWUPS[0]}`
      : FOLLOWUPS[Math.min(i, FOLLOWUPS.length - 1)];
    messages.push({ role: 'user', content: userContent });
    const envelope = { version: 'flop.chat-turn.v1', model: MODEL_SLUG, messages, max_tokens: 512 };
    let out = '';
    const r = await session.turn(envelope, {
      requestId: `t${i}`,
      onText: (txt) => { out += txt; },
    });
    messages.push({ role: 'assistant', content: out });
    console.log(`[多轮] turn ${i + 1}/${TURNS} 完成，输出 ${out.length} 字符，channel=${r.channelId.slice(0, 16)}...`);
  }

  console.log('[多轮] 关闭会话并结算（矿工结算可能需几分钟）...');
  const report = await session.close();
  console.log('[多轮] 结算报告:');
  console.log(JSON.stringify(report, (k, v) => typeof v === 'bigint' ? v.toString() : v, 2));
  await client.disconnect();
  console.log('[多轮] 完成');
}

main().catch((e) => { console.error('[多轮] 失败:', e.message || e); process.exit(1); });
