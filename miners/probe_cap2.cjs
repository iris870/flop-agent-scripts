// 完整校验自愈门槛：benchmarkBurstCaps + calibrationVersions + lastInitialCalibration + pendingHardwareAttestation + declaredGpuInventories + hardwareRevalidationAt
const { ApiPromise, WsProvider } = require('@polkadot/api');
const ADDR = '5H19bUqrgmX7TZ3m4zTet9UhxZAZMyEBVjBpB3PzjzmbkLFQ';
(async () => {
  const api = await ApiPromise.create({ provider: new WsProvider('wss://testnet.flop.network'), noInitWarn: true });
  const h = api.query.hwCalibration;
  const get = async (name) => {
    try {
      const v = await h[name](ADDR);
      return v.toHuman ? v.toHuman() : v.toJSON();
    } catch (e) { return 'ERR ' + e.message; }
  };
  const out = {
    benchmarkBurstCaps: await get('benchmarkBurstCaps'),
    calibrationVersions: await get('calibrationVersions'),
    lastInitialCalibration: await get('lastInitialCalibration'),
    pendingHardwareAttestation: await get('pendingHardwareAttestation'),
    declaredGpuInventories: await get('declaredGpuInventories'),
    hardwareRevalidationAt: await get('hardwareRevalidationAt'),
    calibrationFingerprints: await get('calibrationFingerprints'),
    recoveryRenewals: await get('recoveryRenewals'),
  };
  console.log(JSON.stringify(out, null, 1));
  await api.disconnect();
  process.exit(0);
})().catch((e) => { console.error('ERR', e.message); process.exit(1); });
