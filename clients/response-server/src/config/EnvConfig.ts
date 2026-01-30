import { z } from 'zod';
import * as dotenv from 'dotenv';
import * as path from 'path';
import { fileURLToPath } from 'url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

dotenv.config({ path: path.resolve(__dirname, '../../../../.env') });

const envSchema = z.object({
  MPC_ROOT_KEY: z
    .string()
    .regex(/^0x[a-fA-F0-9]{64}$/, 'Must be a valid hex private key'),
  BITCOIN_NETWORK: z.enum(['regtest', 'testnet']).optional().default('testnet'),
  EVM_RPC_URL: z.string().url('Must be a valid EVM RPC URL'),
});

type EnvConfig = z.infer<typeof envSchema>;

function validateEnv(): EnvConfig {
  try {
    const env = envSchema.parse({
      MPC_ROOT_KEY: process.env.MPC_ROOT_KEY,
      BITCOIN_NETWORK: process.env.BITCOIN_NETWORK,
      EVM_RPC_URL: process.env.EVM_RPC_URL,
    });

    return env;
  } catch (error) {
    if (error instanceof z.ZodError) {
      console.error('❌ Environment validation failed:');
      error.issues.forEach((err) => {
        console.error(`  - ${err.path.join('.')}: ${err.message}`);
      });
      throw new Error('Invalid environment configuration');
    }
    throw error;
  }
}

export const envConfig = validateEnv();
