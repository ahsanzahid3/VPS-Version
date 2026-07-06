"""
executor.py — Trade execution via Raptor Binary.

Sends swap instructions to Raptor (running at http://localhost:8080) and
returns the result. Raptor handles all route finding, instruction building,
JupLend flash loans, and Jet TPU submission.
"""

from __future__ import annotations

import asyncio
import json
import time

import raptor_client as raptor


async def execute_2hop(
    token_mint: str,
    borrow_mint: str,
    borrow_amount: float,
    slippage_bps: int = 500,
    wallet_keypair=None,
    wallet_pubkey: str = None,
) -> tuple[bool, str, dict]:
    """
    2-hop arbitrage via Raptor:
      Leg 1: borrow_mint → token_mint (buy)
      Leg 2: token_mint → borrow_mint (sell)

    Returns (success, details_string, result_dict).
    """
    if not wallet_keypair and not wallet_pubkey:
        return False, "No wallet provided", {}

    if wallet_keypair:
        pubkey = str(wallet_keypair.pubkey())
    else:
        pubkey = wallet_pubkey

    from solders.keypair import Keypair
    from solders.hash import Hash

    borrow_decimals = 9 if "So11" in borrow_mint else 6
    borrow_raw = int(borrow_amount * (10 ** borrow_decimals))

    detected_ms = int(time.time() * 1000)

    # Quote buy leg
    buy_quote = await raptor.quote(borrow_mint, token_mint, borrow_raw, slippage_bps)
    if not buy_quote:
        return False, "Buy quote failed", {}

    buy_out_raw = int(buy_quote.get("outAmount", "0"))
    if buy_out_raw <= 0:
        return False, "Buy leg zero out", {}

    # Quote sell leg
    sell_quote = await raptor.quote(token_mint, borrow_mint, buy_out_raw, slippage_bps)
    if not sell_quote:
        return False, "Sell quote failed", {}

    sent_ms = int(time.time() * 1000)

    # Execute via Raptor (handles flash loan, assembly, submission)
    success, details = await raptor.build_flash_loan_arb(
        token_mint, borrow_mint, borrow_raw,
        pubkey, wallet_keypair,
        slippage_bps=slippage_bps,
    )

    result = {
        "detected_ms": detected_ms,
        "sent_to_raptor_ms": sent_ms,
        "success": success,
        "details": details[:200] if details else "",
    }
    return success, details, result


async def execute_3hop(
    token_mint: str,
    borrow_mint: str,
    repay_mint: str,
    borrow_amount: float,
    slippage_bps: int = 500,
    wallet_keypair=None,
    wallet_pubkey: str = None,
) -> tuple[bool, str, dict]:
    """
    3-hop arbitrage:
      Leg 1: borrow_mint → token_mint (buy on borrow-side pool)
      Leg 2: token_mint → repay_mint (sell on repay-side pool)
      Leg 3: repay_mint → borrow_mint (bridge)

    Raptor handles all routing.
    """
    if not wallet_keypair and not wallet_pubkey:
        return False, "No wallet provided", {}

    if wallet_keypair:
        pubkey = str(wallet_keypair.pubkey())
    else:
        pubkey = wallet_pubkey

    from solders.keypair import Keypair

    borrow_decimals = 9 if "So11" in borrow_mint else 6
    borrow_raw = int(borrow_amount * (10 ** borrow_decimals))
    detected_ms = int(time.time() * 1000)

    # Leg 1 quote
    q1 = await raptor.quote(borrow_mint, token_mint, borrow_raw, slippage_bps)
    if not q1:
        return False, "Leg 1 quote failed", {}

    leg1_out = int(q1.get("outAmount", "0"))
    if leg1_out <= 0:
        return False, "Leg 1 zero out", {}

    # Leg 2 + Leg 3 quotes
    q2 = await raptor.quote(token_mint, repay_mint, leg1_out, slippage_bps)
    if not q2:
        return False, "Leg 2 quote failed", {}
    leg2_out = int(q2.get("outAmount", "0"))

    q3 = await raptor.quote(repay_mint, borrow_mint, leg2_out, slippage_bps)
    if not q3:
        return False, "Leg 3 (bridge) quote failed", {}

    sent_ms = int(time.time() * 1000)

    # Get swap instructions for all 3 legs
    ix1 = await raptor.swap_instructions(q1, pubkey, compute_token_ledger=True)
    ix2 = await raptor.swap_instructions(q2, pubkey)
    ix3 = await raptor.swap_instructions(q3, pubkey)
    if not all((ix1, ix2, ix3)):
        return False, "Failed to get swap instructions", {}

    # Assemble transaction manually
    from solders.compute_budget import set_compute_unit_limit, set_compute_unit_price
    from solders.instruction import Instruction as Ins
    from solders.message import MessageV0
    from solders.transaction import VersionedTransaction
    from solders.hash import Hash

    priority_lamports = 5000
    cu_budget = 800_000
    cu_price = max(1, int(round(priority_lamports * 1_000_000 / cu_budget)))

    ixs = [
        set_compute_unit_price(cu_price),
        set_compute_unit_limit(cu_budget),
    ]

    seen_setup = set()
    for src in (ix1, ix2, ix3):
        for raw in src.get("setupInstructions", []):
            key = (raw["programId"], raw["data"])
            if key not in seen_setup:
                seen_setup.add(key)
                ixs.append(raptor._deserialize_instruction(raw))

    if "tokenLedgerInstruction" in ix1:
        ixs.append(raptor._deserialize_instruction(ix1["tokenLedgerInstruction"]))

    ixs.append(raptor._deserialize_instruction(ix1["swapInstruction"]))
    ixs.append(raptor._deserialize_instruction(ix2["swapInstruction"]))
    ixs.append(raptor._deserialize_instruction(ix3["swapInstruction"]))

    seen_cleanup = set()
    for src in (ix1, ix2, ix3):
        for raw in src.get("cleanupInstruction", []):
            key = (raw["programId"], raw["data"])
            if key not in seen_cleanup:
                seen_cleanup.add(key)
                ixs.append(raptor._deserialize_instruction(raw))

    alt_addrs = list(set(
        Pubkey.from_string(a) for src in (ix1, ix2, ix3)
        for a in src.get("addressLookupTableAddresses", [])
    ))

    blockhash = await raptor._get_blockhash()
    if not blockhash:
        return False, "No blockhash", {}

    message = MessageV0.try_compile(pubkey, ixs, alt_addrs, Hash.from_string(blockhash))
    tx = VersionedTransaction(message, [wallet_keypair])
    import base64
    tx_b64 = base64.b64encode(bytes(tx.serialize())).decode()

    result = await raptor.send_transaction(tx_b64)
    if result is None:
        return False, "Send failed", {}

    sig = result.get("signature", "unknown")
    confirm = await raptor.confirm_transaction(sig)
    status = confirm.get("status")

    success = status == "confirmed"
    result_dict = {
        "detected_ms": detected_ms,
        "sent_to_raptor_ms": sent_ms,
        "success": success,
        "details": f"{status}: {sig}",
    }
    return success, f"{status}: {sig}", result_dict
