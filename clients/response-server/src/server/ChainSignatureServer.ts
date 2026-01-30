import * as bitcoin from 'bitcoinjs-lib';
import type {
  SignBidirectionalEvent,
  PendingTransaction,
  TransactionOutput,
  ServerConfig,
  SignatureResponse,
} from '../types';
import { serverConfigSchema } from '../types';
import { CryptoUtils } from '../modules/CryptoUtils';
import { CONFIG } from '../config/Config';
import { RequestIdGenerator } from '../modules/RequestIdGenerator';
import { EthereumMonitor } from '../modules/ethereum/EthereumMonitor';
import { BitcoinMonitor } from '../modules/bitcoin/BitcoinMonitor';
import { OutputSerializer } from '../modules/OutputSerializer';
import {
  SubstrateBidirectionalRequest,
  SubstrateMonitor,
  SubstrateSignatureRequest,
} from '../modules/SubstrateMonitor';
import {
  getNamespaceFromCaip2,
  SerializationFormat,
} from '../modules/ChainUtils';
import { handleBitcoinBidirectional } from '../modules/bitcoin/BidirectionalHandler';
import { handleEthereumBidirectional } from '../modules/ethereum/BidirectionalHandler';
import { BidirectionalHandlerContext } from '../modules/shared/BidirectionalContext';

import * as borsh from 'borsh';


const pendingTransactions = new Map<string, PendingTransaction>();

const getNetwork = (config: ServerConfig) => {
  switch (config.bitcoinNetwork) {
    case 'testnet':
      return bitcoin.networks.testnet;
    case 'regtest':
      return bitcoin.networks.regtest;
  }
};

export class ChainSignatureServer {
  private pollCounter = 0;
  private config: ServerConfig;
  private monitorIntervalId: NodeJS.Timeout | null = null;
  private readyPromise: Promise<void>;
  private resolveReady: (() => void) | null = null;
  private substrateMonitor: SubstrateMonitor | null = null;
  private inProgressTransactions = new Set<string>();

  constructor(config: ServerConfig) {
    try {
      this.config = serverConfigSchema.parse(config);
    } catch (error) {
      if (error instanceof Error && 'issues' in error) {
        const zodError = error as {
          issues: Array<{ path: string[]; message: string }>;
        };
        console.error('❌ Server configuration validation failed:');
        zodError.issues.forEach((err) => {
          console.error(`  - ${err.path.join('.')}: ${err.message}`);
        });
      }
      throw new Error('Invalid server configuration');
    }

    this.readyPromise = new Promise((resolve) => {
      this.resolveReady = resolve;
    });

    if (this.config.substrateWsUrl) {
      this.substrateMonitor = new SubstrateMonitor(this.config.substrateWsUrl);
    }
  }

  async start() {
    console.log('🚀 Response Server');

    if (this.substrateMonitor) {
      await this.connectToSubstrate();
    }

    this.startTransactionMonitor();

    this.resolveReady?.();
  }

  private async connectToSubstrate() {
    if (!this.substrateMonitor) return;

    try {
      await this.substrateMonitor.connect();
      console.log('✅ Connected to Substrate node');

      await this.substrateMonitor.subscribeToEvents({
        onSignatureRequested: async (event: SubstrateSignatureRequest) => {
          console.log(
            { sender: event.sender },
            '📝 Substrate SignatureRequested'
          );
          try {
            await this.handleSubstrateSignatureRequest(event);
          } catch (error) {
            console.log(
              { error },
              'Error processing Substrate signature request'
            );
          }
        },

        onSignBidirectional: async (event: SubstrateBidirectionalRequest) => {
          console.log(
            { sender: event.sender, caip2Id: event.caip2Id },
            '📨 Substrate SignBidirectionalRequested'
          );
          try {
            await this.handleSubstrateBidirectional(event);
          } catch (error) {
            console.log(
              { error },
              'Error processing Substrate bidirectional request'
            );
          }
        },

        onRespondBidirectional: async (event: any) => {
          console.log(
            { requestId: event.requestId, responder: event.responder },
            '📖 Substrate RespondBidirectionalEvent'
          );
        },
      });
    } catch (error) {
      console.log({ error }, 'Failed to connect to Substrate');
    }
  }

  private startTransactionMonitor() {
    this.monitorIntervalId = setInterval(async () => {
      this.pollCounter++;

      if (pendingTransactions.size > 0 && this.pollCounter % 12 === 1) {
        console.log(
          `📊 Monitoring pending transactions (count=${pendingTransactions.size})`
        );
      }

      for (const [txHash, txInfo] of pendingTransactions.entries()) {
        if (txInfo.checkCount > 0) {
          let skipFactor = 1;

          if (txInfo.namespace === 'bip122') {
            if (txInfo.checkCount > 10) skipFactor = 12;
            else if (txInfo.checkCount > 5) skipFactor = 6;
            else skipFactor = 2;
          } else {
            if (txInfo.checkCount > 20) skipFactor = 12;
            else if (txInfo.checkCount > 10) skipFactor = 6;
            else if (txInfo.checkCount > 5) skipFactor = 2;
          }

          if (this.pollCounter % skipFactor !== 0) {
            continue;
          }
        }

        try {
          const result =
            txInfo.namespace === 'bip122'
              ? await BitcoinMonitor.waitForTransactionAndGetOutput(
                  txHash,
                  txInfo.prevouts,
                  this.config
                )
              : await EthereumMonitor.waitForTransactionAndGetOutput(
                  txHash,
                  txInfo.caip2Id,
                  txInfo.explorerDeserializationSchema,
                  txInfo.fromAddress,
                  txInfo.nonce,
                  this.config
                );

          txInfo.checkCount++;

          switch (result.status) {
            case 'pending':
              break;

            case 'success':
              if (this.inProgressTransactions.has(txHash)) {
                break;
              }
              this.inProgressTransactions.add(txHash);
              try {
                await this.handleCompletedTransaction(txHash, txInfo, {
                  success: result.success!,
                  output: result.output,
                });
                pendingTransactions.delete(txHash);
              } finally {
                this.inProgressTransactions.delete(txHash);
              }
              break;

            case 'error':
              if (this.inProgressTransactions.has(txHash)) {
                break;
              }
              this.inProgressTransactions.add(txHash);
              try {
                await this.handleFailedTransaction(txHash, txInfo);
                pendingTransactions.delete(txHash);
              } finally {
                this.inProgressTransactions.delete(txHash);
              }
              break;

            case 'fatal_error':
              console.error(
                `Fatal error for transaction ${txHash}: ${result.reason}`
              );
              pendingTransactions.delete(txHash);
              break;
          }
        } catch (error) {
          console.error(
            `Unexpected error polling ${txHash}: ${
              error instanceof Error ? error.message : String(error)
            }`
          );
          txInfo.checkCount++;
        }
      }
    }, CONFIG.POLL_INTERVAL_MS);
  }

  private async handleCompletedTransaction(
    txHash: string,
    txInfo: PendingTransaction,
    result: TransactionOutput
  ) {
    console.log(`✅ Transaction completed: ${txHash}`);

    const requestId = txInfo.requestId;
    if (!requestId) {
      throw new Error(`Missing request ID for tx ${txHash}`);
    }
    const serializedOutput = await OutputSerializer.serialize(
      result.output,
      SerializationFormat.Borsh,
      txInfo.callbackSerializationSchema
    );

    const requestIdBytes = Buffer.from(requestId.slice(2), 'hex');
    const signature = await CryptoUtils.signBidirectionalResponse(
      requestIdBytes,
      serializedOutput,
      this.config.mpcRootKey
    );

    try {
      if (this.substrateMonitor) {
        await this.substrateMonitor.sendRespondBidirectional(
          requestIdBytes,
          serializedOutput,
          signature
        );
        console.log('✅ Response sent to Substrate');
      }

      pendingTransactions.delete(txHash);
    } catch (error) {
      console.error(
        `Error sending response for ${txHash}: ${
          error instanceof Error ? error.message : String(error)
        }`
      );
      console.error(
        '🔍 Borsh serialization context',
        txInfo.callbackSerializationSchema,
        result.output
      );
    }
  }

  private async handleFailedTransaction(
    txHash: string,
    txInfo: PendingTransaction
  ) {
    console.warn(`❌ Transaction failed: ${txHash}`);

    try {
      const MAGIC_ERROR_PREFIX = Buffer.from([0xde, 0xad, 0xbe, 0xef]);

      const errorSchema = { struct: { error: 'bool' } };
      const borshData = borsh.serialize(errorSchema, { error: true });
      const errorData = Buffer.concat([MAGIC_ERROR_PREFIX, borshData]);

      const serializedOutput = new Uint8Array(errorData);

      const requestId = txInfo.requestId;
      if (!requestId) {
        throw new Error(`Missing request ID for tx ${txHash}`);
      }
      const requestIdBytes = Buffer.from(requestId.slice(2), 'hex');
      const signature = await CryptoUtils.signBidirectionalResponse(
        requestIdBytes,
        serializedOutput,
        this.config.mpcRootKey
      );

      if (this.substrateMonitor) {
        await this.substrateMonitor.sendRespondBidirectional(
          requestIdBytes,
          serializedOutput,
          signature
        );
        console.log('✅ Error response sent to Substrate');
      }
    } catch (error) {
      console.error(
        `Error sending error response for ${txHash}: ${
          error instanceof Error ? error.message : String(error)
        }`
      );
    }
  }

  private getSubstrateBidirectionalContext(): BidirectionalHandlerContext {
    return {
      sendSignatures: async (
        requestIds: Uint8Array[],
        signatures: SignatureResponse[]
      ) => {
        for (let i = 0; i < requestIds.length; i++) {
          await this.substrateMonitor!.sendSignatureResponse(
            requestIds[i],
            signatures[i]
          );
        }
      },
      config: this.config,
      pendingTransactions,
      source: 'polkadot',
    };
  }

  private async handleSubstrateSignatureRequest(
    event: SubstrateSignatureRequest
  ) {
    const path = Buffer.from(event.path.slice(2), 'hex').toString();
    const algo = Buffer.from(event.algo.slice(2), 'hex').toString();
    const dest =
      event.dest === '0x'
        ? ''
        : Buffer.from(event.dest.slice(2), 'hex').toString();
    const params = Buffer.from(event.params.slice(2), 'hex').toString();
    const chainId = Buffer.from(event.chainId.slice(2), 'hex').toString();

    console.log({ path, algo, chainId, params: params || '(empty)' });

    const requestId = RequestIdGenerator.generateRequestIdStringChainId(
      event.sender,
      Array.from(event.payload),
      path,
      event.keyVersion,
      chainId,
      algo,
      dest,
      params
    );

    console.log({ requestId }, '🔑 Request ID');

    const derivedPrivateKey = await CryptoUtils.deriveSigningKeyWithChainId(
      this.config.mpcRootKey,
      'polkadot:2034'
    );

    const signature = await CryptoUtils.signMessage(
      Array.from(event.payload),
      derivedPrivateKey
    );

    await this.substrateMonitor!.sendSignatureResponse(
      Buffer.from(requestId.slice(2), 'hex'),
      signature
    );

    console.log('✅ Signature sent to Substrate');
  }

  private async handleSubstrateBidirectional(
    event: SubstrateBidirectionalRequest
  ) {
    console.log(`🔍 Server received sender: ${event.sender}`);
    console.log(`🔍 Server received path: ${event.path}`);

    const path = Buffer.from(event.path.slice(2), 'hex').toString();
    const algo = Buffer.from(event.algo.slice(2), 'hex').toString();
    const dest =
      event.dest === '0x'
        ? ''
        : Buffer.from(event.dest.slice(2), 'hex').toString();
    const params = Buffer.from(event.params.slice(2), 'hex').toString();

    const namespace = getNamespaceFromCaip2(event.caip2Id);

    const derivedPrivateKey = await CryptoUtils.deriveSigningKeyWithChainId(
      this.config.mpcRootKey,
      'polkadot:2034'
    );

    console.log(`🔍 Path for key derivation: ${path}`);
    console.log(`🔍 Sender for key derivation: ${event.sender}`);
    console.log(
      `🔍 Private key (first 10 chars): ${derivedPrivateKey.slice(0, 12)}...`
    );

    const normalizedEvent: SignBidirectionalEvent = {
      sender: event.sender,
      serializedTransaction: event.serializedTransaction,
      caip2Id: event.caip2Id,
      keyVersion: event.keyVersion,
      path,
      algo,
      dest,
      params,
      outputDeserializationSchema: event.outputDeserializationSchema,
      respondSerializationSchema: event.respondSerializationSchema,
    };

    if (namespace === 'bip122') {
      await handleBitcoinBidirectional(
        normalizedEvent,
        this.getSubstrateBidirectionalContext(),
        derivedPrivateKey
      );
      return;
    }

    if (namespace === 'eip155') {
      await handleEthereumBidirectional(
        normalizedEvent,
        this.getSubstrateBidirectionalContext(),
        derivedPrivateKey
      );
      return;
    }

    throw new Error(`Unsupported namespace: ${namespace}`);
  }

  async waitUntilReady(timeoutMs = 2_000): Promise<void> {
    const timeoutPromise = new Promise<void>((_, reject) => {
      const id = setTimeout(() => {
        clearTimeout(id);
        reject(
          new Error(
            `ChainSignatureServer readiness timed out after ${timeoutMs}ms`
          )
        );
      }, timeoutMs);
    });

    await Promise.race([this.readyPromise, timeoutPromise]);
  }

  async shutdown() {
    console.log('🛑 Shutting down...');
    if (this.monitorIntervalId !== null) {
      clearInterval(this.monitorIntervalId);
      this.monitorIntervalId = null;
    }
    if (this.substrateMonitor) {
      await this.substrateMonitor.disconnect();
      this.substrateMonitor = null;
    }
  }
}
