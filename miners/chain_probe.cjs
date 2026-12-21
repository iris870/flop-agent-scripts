// 一次性探测：链上 balance + nonce + fee multiplier + 当前块（本机 @polkadot 直连）
// 地址从命令行参数传入（argv[2]），支持多矿工。
const { ApiPromise, HttpProvider } = require('@polkadot/api');
const ADDR = process.argv[2];
if (!ADDR) { console.error('ERR: missing address arg'); process.exit(1); }
(async () => {
  const api = await ApiPromise.create({ provider: new HttpProvider('https://testnet.flop.network'), noInitWarn: true });
  const [acct, m, head] = await Promise.all([
    api.query.system.account(ADDR),
    api.query.transactionPayment.nextFeeMultiplier(),
    api.rpc.chain.getHeader(),
  ]);
  const free = acct.data.free.toJSON();
  const reserved = acct.data.reserved.toJSON();
  const nonce = acct.nonce.toNumber();
  const mult = Number(m.toString()) / 1e18;
  // free/reserved 是 1e18 wei，/1e18 = FLOP
  const freeFlop = Number(free) / 1e18;
  const reservedFlop = Number(reserved) / 1e18;
  console.log(JSON.stringify({
    nonce, free_wei: free, reserved_wei: reserved,
    free_flop: freeFlop, reserved_flop: reservedFlop,
    fee_multiplier: mult, block: head.number.toNumber(),
  }));
  await api.disconnect();
  process.exit(0);
})().catch((e) => { console.error('ERR', e.message); process.exit(1); });
