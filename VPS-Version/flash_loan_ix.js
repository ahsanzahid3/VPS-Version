#!/usr/bin/env node
/**
 * flash_loan_ix.js — JupLend flash loan instruction builder
 *
 * ONLY produces the borrow and payback instructions as JSON.
 * Does NOT build transactions, swaps, or send anything.
 *
 * Two ways to use this file, same underlying logic either way:
 *
 * 1. CLI / subprocess mode (unchanged, kept as a fallback):
 *      BORROW_AMOUNT=1 ASSET=So1111...112 SIGNER=... RPC_URL=... node flash_loan_ix.js
 *    Prints one JSON line to stdout. This is what dex_router.py falls back to
 *    if the persistent bridge_daemon.mjs isn't running.
 *
 * 2. Library mode (used by bridge_daemon.mjs):
 *      import { getFlashLoanIx } from './flash_loan_ix.js';
 *      const result = await getFlashLoanIx({ borrowAmount, assetAddress, decimals, signerAddress, rpcUrl, market, connection });
 *    Accepts an optional pre-built `connection` so the daemon can reuse one
 *    warm @solana/web3.js Connection (and its keep-alive HTTP socket to the
 *    RPC) across many calls instead of creating a fresh one every time.
 *
 * Output format:
 * {
 *   "borrowIx":  { "programId": "base58", "keys": [...], "data": "base64" },
 *   "paybackIx": { ... },
 *   "paybackRaw": <number>
 * }
 */

import { Connection, PublicKey } from '@solana/web3.js';
import BN from 'bn.js';
import { getFlashloanIx } from '@jup-ag/lend/flashloan';
import { pathToFileURL } from 'url';

function serializeIx(ix) {
  return {
    programId: ix.programId.toBase58(),
    keys: ix.keys.map(k => ({
      pubkey: k.pubkey.toBase58(),
      isSigner: k.isSigner,
      isWritable: k.isWritable,
    })),
    data: ix.data.toString('base64'),
  };
}

/**
 * Core logic, callable directly (library mode) or via the CLI entrypoint
 * below (subprocess mode). Behavior is identical either way -- only the
 * transport (in-process call vs. subprocess + stdout) differs.
 */
export async function getFlashLoanIx({
  borrowAmount,
  assetAddress,
  decimals = 9,
  signerAddress,
  rpcUrl,
  market = 'main',
  connection = null,
}) {
  if (!signerAddress) throw new Error('signerAddress is required');
  if (!rpcUrl && !connection) throw new Error('rpcUrl (or a pre-built connection) is required');

  const decimalFactor = Math.pow(10, decimals);
  const conn = connection || new Connection(rpcUrl, 'confirmed');
  const signer = new PublicKey(signerAddress);
  const asset = new PublicKey(assetAddress);
  const amount = new BN(Math.floor(borrowAmount * decimalFactor));

  const { borrowIx, paybackIx } = await getFlashloanIx({
    connection: conn,
    signer,
    amount,
    asset,
    market,
  });

  const paybackRaw = Number(paybackIx.data.readBigUInt64LE(8));

  return {
    borrowIx: serializeIx(borrowIx),
    paybackIx: serializeIx(paybackIx),
    paybackRaw,
  };
}

// ── CLI / subprocess entrypoint (unchanged behavior) ──────────────────
async function mainCli() {
  const borrowAmount = parseFloat(process.env.BORROW_AMOUNT || '0.1');
  const assetAddress = process.env.ASSET || 'So11111111111111111111111111111111111111112';
  const decimals = parseInt(process.env.DECIMALS || '9');
  const signerAddress = process.env.SIGNER;
  const rpcUrl = process.env.RPC_URL;
  const market = process.env.MARKET || 'main';

  const result = await getFlashLoanIx({ borrowAmount, assetAddress, decimals, signerAddress, rpcUrl, market });
  console.log(JSON.stringify(result));
}

// Only run the CLI entrypoint when this file is executed directly
// (`node flash_loan_ix.js`), not when imported by bridge_daemon.mjs.
const isMainModule = process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href;
if (isMainModule) {
  mainCli().catch(err => {
    console.error(err.message);
    process.exit(1);
  });
}
