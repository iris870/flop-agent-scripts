// 查链上校准 cap 状态：benchmarkBurstCaps + 校准记录，决定自愈门槛
const { ApiPromise, WsProvider } = require('@polkadot/api');
const ADDR = '5H19bUqrgmX7TZ3m4zTet9UhxZAZMyEBVjBpB3PzjzmbkLFQ';
(async () => {
  const api = await ApiPromise.create({ provider: new WsProvider('wss://testnet.flop.network'), noInitWarn: true });
  const head = await api.rpc.chain.getHeader();
  const block = head.number.toNumber();

  // 列出含 calibr 的 pallet 名
  const calibrPallets = Object.keys(api.query).filter(k => /calib|hw|cap/i.test(k));
  console.log('== pallets matching calib/hw/cap ==', JSON.stringify(calibrPallets));

  // 尝试 hwCalibration.benchmarkBurstCaps
  let capResult = null, capErr = null;
  try {
    if (api.query.hwCalibration && api.query.hwCalibration.benchmarkBurstCaps) {
      const cap = await api.query.hwCalibration.benchmarkBurstCaps(ADDR);
      capResult = cap.toHuman ? cap.toHuman() : cap.toJSON();
    } else {
      capErr = 'no hwCalibration.benchmarkBurstCaps';
    }
  } catch (e) { capErr = e.message; }

  console.log('== benchmarkBurstCaps ==', JSON.stringify(capResult), capErr ? ('ERR ' + capErr) : '');

  // 尝试读存储 key 的所有 hwCalibration entries 里含本地址的
  if (api.query.hwCalibration) {
    const keys = Object.keys(api.query.hwCalibration);
    console.log('== hwCalibration storage keys ==', JSON.stringify(keys));
  }

  console.log(JSON.stringify({ block }));
  await api.disconnect();
  process.exit(0);
})().catch((e) => { console.error('ERR', e.message); process.exit(1); });
