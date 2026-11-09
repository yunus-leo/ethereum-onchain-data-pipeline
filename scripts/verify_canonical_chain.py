
"""Compare stored Ethereum blocks against the finalized canonical chain.

This script is read-only. It does not modify raw tables or checkpoints.
"""

import argparse
import logging
import os
from pathlib import Path

import requests
from dotenv import load_dotenv
from sqlalchemy import text

from ethereum_pipeline.canonical_chain import (
    validate_canonical_block,
    validate_chain_continuity,
)
from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging
from ethereum_pipeline.rpc import rpc_call


MAX_BLOCKS = 10


def load_stored_blocks(engine, start_block, end_block):
    """Retrieve stored block metadata for the requested range."""

    with engine.connect() as conn:
        rows = conn.execute(
            text("""
                SELECT
                    block_number,
                    block_hash,
                    parent_hash
                FROM raw.blocks
                WHERE block_number BETWEEN :start_block AND :end_block
                ORDER BY block_number
            """),
            {
                "start_block": start_block,
                "end_block": end_block,
            },
        ).mappings().all()

    return [dict(row) for row in rows]


def verify_canonical_range(
    engine,
    session,
    rpc_url,
    start_block,
    end_block,
    finalized_height,
    logger,
):
    """Verify stored blocks against Ethereum's finalized canonical chain."""

    if end_block > finalized_height:
        raise RuntimeError(
            f"Verification end block {end_block} exceeds "
            f"finalized height {finalized_height}"
        )

    stored_blocks = load_stored_blocks(
        engine,
        start_block,
        end_block,
    )

    expected_numbers = list(range(start_block, end_block + 1))
    actual_numbers = [
        block["block_number"] for block in stored_blocks
    ]

    if actual_numbers != expected_numbers:
        missing_blocks = sorted(
            set(expected_numbers) - set(actual_numbers)
        )
        raise RuntimeError(
            f"Stored block range is incomplete. Missing blocks: "
            f"{missing_blocks}"
        )

    # First verify that the stored blocks form a continuous chain.
    validate_chain_continuity(
        stored_blocks,
        source="stored",
    )

    logger.info(
        "Stored chain continuity passed: blocks=%s-%s",
        start_block,
        end_block,
    )

    # Then compare every stored block against Ethereum RPC.
    for stored_block in stored_blocks:
        block_number = stored_block["block_number"]

        canonical_block = rpc_call(
            session,
            rpc_url,
            "eth_getBlockByNumber",
            [hex(block_number), False],
        )

        validate_canonical_block(
            block_number=block_number,
            stored_hash=stored_block["block_hash"],
            stored_parent_hash=stored_block["parent_hash"],
            canonical_block=canonical_block,
        )

        logger.info(
            "Canonical verification passed: block=%s hash=%s",
            block_number,
            stored_block["block_hash"],
        )

    logger.info(
        "Canonical-chain verification successful: "
        "blocks=%s-%s total=%s",
        start_block,
        end_block,
        len(stored_blocks),
    )

    return len(stored_blocks)


def main():
    parser = argparse.ArgumentParser(
        description="Verify stored Ethereum blocks against the canonical chain"
    )

    parser.add_argument("--start-block", type=int, required=True)
    parser.add_argument("--end-block", type=int, required=True)

    args = parser.parse_args()

    if args.start_block < 0 or args.end_block < args.start_block:
        parser.error("Invalid block range")

    if args.end_block - args.start_block + 1 > MAX_BLOCKS:
        parser.error(
            f"Maximum verification range is {MAX_BLOCKS} blocks"
        )

    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(dotenv_path=project_root / ".env")

    rpc_url = os.getenv("ETHEREUM_RPC_URL")

    if not rpc_url or not rpc_url.strip():
        raise RuntimeError("Missing ETHEREUM_RPC_URL")

    logger = setup_logging()
    engine = get_engine()

    try:
        with requests.Session() as session:
            finalized_block = rpc_call(
                session,
                rpc_url,
                "eth_getBlockByNumber",
                ["finalized", False],
            )

            if not isinstance(finalized_block, dict):
                raise RuntimeError(
                    "Unable to retrieve Ethereum finalized block"
                )

            if not finalized_block.get("number"):
                raise RuntimeError(
                    "Finalized block response is missing its number"
                )

            finalized_height = int(
                finalized_block["number"],
                16,
            )

            verify_canonical_range(
                engine=engine,
                session=session,
                rpc_url=rpc_url,
                start_block=args.start_block,
                end_block=args.end_block,
                finalized_height=finalized_height,
                logger=logger,
            )

    except Exception:
        logger.exception("Canonical-chain verification failed")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
