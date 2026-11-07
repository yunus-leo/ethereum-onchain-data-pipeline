import unittest
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import text

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.queries import (
    INSERT_BLOCK,
    INSERT_TRANSACTIONS,
    INSERT_RECEIPTS,
)


PIPELINE_NAME = "ethereum_mainnet"
TEST_BLOCK_NUMBER = 999999996


class TestIngestionAtomicity(unittest.TestCase):

    def test_full_ingestion_rollback(self):
        """Verify atomic rollback across raw tables and checkpoint."""

        engine = get_engine()

        # Unique identifiers prevent collisions between test runs.
        block_hash = "0x" + uuid4().hex + uuid4().hex
        transaction_hash = "0x" + uuid4().hex + uuid4().hex

        try:
            with engine.connect() as conn:
                original_checkpoint = conn.execute(
                    text("""
                        SELECT last_processed_block
                        FROM control.pipeline_checkpoints
                        WHERE pipeline_name = :name
                    """),
                    {"name": PIPELINE_NAME},
                ).scalar_one_or_none()

            self.assertIsNotNone(
                original_checkpoint,
                "Expected an existing pipeline checkpoint",
            )

            with self.assertRaisesRegex(
                RuntimeError,
                "Simulated ingestion failure",
            ):
                with engine.begin() as conn:

                    # 1. Insert synthetic block.
                    conn.execute(
                        INSERT_BLOCK,
                        {
                            "block_hash": block_hash,
                            "block_number": TEST_BLOCK_NUMBER,
                            "parent_hash": "0x" + "a" * 64,
                            "block_timestamp": datetime.now(
                                timezone.utc
                            ),
                            "gas_limit": 30000000,
                            "gas_used": 21000,
                            "base_fee_per_gas": 1000000000,
                        },
                    )

                    # 2. Insert synthetic transaction.
                    conn.execute(
                        INSERT_TRANSACTIONS,
                        {
                            "transaction_hash": transaction_hash,
                            "block_hash": block_hash,
                            "block_number": TEST_BLOCK_NUMBER,
                            "transaction_index": 0,
                            "from_address": "0x" + "1" * 40,
                            "to_address": "0x" + "2" * 40,
                            "value_wei": 1000000000000000000,
                            "gas_limit": 21000,
                            "gas_price_wei": 1000000000,
                            "nonce": 0,
                            "transaction_type": 2,
                        },
                    )

                    # 3. Insert synthetic receipt.
                    conn.execute(
                        INSERT_RECEIPTS,
                        {
                            "transaction_hash": transaction_hash,
                            "block_hash": block_hash,
                            "block_number": TEST_BLOCK_NUMBER,
                            "status": 1,
                            "gas_used": 21000,
                            "effective_gas_price_wei": 1000000000,
                            "contract_address": None,
                        },
                    )

                    # 4. Temporarily advance checkpoint.
                    result = conn.execute(
                        text("""
                            UPDATE control.pipeline_checkpoints
                            SET last_processed_block = :next_block
                            WHERE pipeline_name = :name
                        """),
                        {
                            "next_block": original_checkpoint + 1,
                            "name": PIPELINE_NAME,
                        },
                    )

                    self.assertEqual(result.rowcount, 1)

                    # Simulate failure before transaction commit.
                    raise RuntimeError(
                        "Simulated ingestion failure"
                    )

            # Verify no changes survived the rollback.
            with engine.connect() as conn:

                for table, column, value in [
                    ("raw.blocks", "block_hash", block_hash),
                    (
                        "raw.transactions",
                        "transaction_hash",
                        transaction_hash,
                    ),
                    (
                        "raw.receipts",
                        "transaction_hash",
                        transaction_hash,
                    ),
                ]:
                    count = conn.execute(
                        text(f"""
                            SELECT COUNT(*)
                            FROM {table}
                            WHERE {column} = :value
                        """),
                        {"value": value},
                    ).scalar_one()

                    self.assertEqual(
                        count,
                        0,
                        f"Rollback failed for {table}",
                    )

                checkpoint_after = conn.execute(
                    text("""
                        SELECT last_processed_block
                        FROM control.pipeline_checkpoints
                        WHERE pipeline_name = :name
                    """),
                    {"name": PIPELINE_NAME},
                ).scalar_one()

                self.assertEqual(
                    checkpoint_after,
                    original_checkpoint,
                    "Checkpoint changed despite rollback",
                )

        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
