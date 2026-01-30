import { ChainSignatureServer } from '../server/ChainSignatureServer.js';
import { envConfig } from '../config/EnvConfig.js';
import type { ServerConfig } from '../types/index.js';

async function main() {
  const config: ServerConfig = {
    mpcRootKey: envConfig.MPC_ROOT_KEY,
    evmRpcUrl: envConfig.EVM_RPC_URL,
    verbose: process.env.VERBOSE === 'true',
    bitcoinNetwork: envConfig.BITCOIN_NETWORK,
    substrateWsUrl: process.env.SUBSTRATE_WS_URL,
  };

  const server = new ChainSignatureServer(config);
  await server.start();

  process.on('SIGINT', async () => {
    console.log('\n🛑 Shutting down...');
    await server.shutdown();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    await server.shutdown();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error('❌ Fatal error:', err);
  process.exit(1);
});
