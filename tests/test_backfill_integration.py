"""PostgreSQL integration tests for the historical backfill write path.

Run with DB_NAME=ethereum_backfill_test. Tests never run on the main database.
They use a synthetic block that is rolled back on purpose, plus a conflict
against an existing historical block. No Ethereum RPC calls are made.
"""

import os
import unittest
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging
from scripts.backfill_blocks import backfill_one_block, PIPELINE_NAME

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

TEST_DB = "ethereum_backfill_test"
SYNTHETIC_HEIGHT = 26349000
SYNTHETIC_BLOCK_HASH = "0x" + "a" * 64
SYNTHETIC_TX_HASH = "0x" + "b" * 64
INVALID_RECEIPT_TX_HASH = "0x" + "c" * 64
SOURCE_HEIGHT = 26349041


@unittest.skipUnless(
    os.getenv("DB_NAME") == TEST_DB,
    "Set DB_NAME=ethereum_backfill_test to run isolated integration tests",
)
class TestBackfillDatabaseIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = get_engine()
        cls.logger = setup_logging()

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def read_state(self, conn):
        return conn.execute(text("""
            SELECT
                (SELECT COUNT(*) FROM raw.blocks) AS blocks,
                (SELECT COUNT(*) FROM raw.transactions) AS txs,
                (SELECT COUNT(*) FROM raw.receipts) AS receipts,
                (SELECT last_processed_block FROM control.pipeline_checkpoints
                    WHERE pipeline_name = :name) AS checkpoint
        """), {"name": PIPELINE_NAME}).one()

    def test_foreign_key_failure_rolls_back_entire_backfill(self):
        with self.engine.connect() as conn:
            count = conn.execute(text("""
                SELECT COUNT(*) FROM raw.blocks WHERE block_number = :height
            """), {"height": SYNTHETIC_HEIGHT}).scalar_one()
            if count:
                self.skipTest("Synthetic height is already occupied")
            source_block = dict(conn.execute(text("""
                SELECT * FROM raw.blocks WHERE block_number = :height
            """), {"height": SOURCE_HEIGHT}).mappings().one())
            source_tx = dict(conn.execute(text("""
                SELECT * FROM raw.transactions
                WHERE block_number = :height ORDER BY transaction_index LIMIT 1
            """), {"height": SOURCE_HEIGHT}).mappings().one())
            source_receipt = dict(conn.execute(text("""
                SELECT * FROM raw.receipts
                WHERE transaction_hash = :hash
            """), {"hash": source_tx["transaction_hash"]}).mappings().one())
            before = self.read_state(conn)

        source_block.update(block_number=SYNTHETIC_HEIGHT,
                            block_hash=SYNTHETIC_BLOCK_HASH)
        source_tx.update(block_number=SYNTHETIC_HEIGHT,
                         block_hash=SYNTHETIC_BLOCK_HASH,
                         transaction_hash=SYNTHETIC_TX_HASH)
        # This receipt references a transaction that does not exist. The block
        # and transaction INSERTs occur first; the receipt's FK must fail.
        source_receipt.update(block_number=SYNTHETIC_HEIGHT,
                              block_hash=SYNTHETIC_BLOCK_HASH,
                              transaction_hash=INVALID_RECEIPT_TX_HASH)
        extracted = {
            "block": {
                "number": hex(SYNTHETIC_HEIGHT),
                "hash": SYNTHETIC_BLOCK_HASH,
                "parentHash": source_block["parent_hash"],
            },
            "block_record": source_block,
            "transaction_records": [source_tx],
            "receipt_records": [source_receipt],
            "block_gas": source_block["gas_used"],
        }
        with self.assertRaises(IntegrityError):
            backfill_one_block(self.engine, SYNTHETIC_HEIGHT, extracted, self.logger)

        with self.engine.connect() as conn:
            self.assertEqual(self.read_state(conn), before)
            count = conn.execute(text("""
                SELECT COUNT(*) FROM raw.blocks WHERE block_number = :height
            """), {"height": SYNTHETIC_HEIGHT}).scalar_one()
            self.assertEqual(count, 0)

    def test_conflicting_existing_block_is_rejected_without_writes(self):
        with self.engine.connect() as conn:
            original = dict(conn.execute(text("""
                SELECT * FROM raw.blocks WHERE block_number = :height
            """), {"height": SOURCE_HEIGHT}).mappings().one())
            before = self.read_state(conn)

        conflicting_hash = SYNTHETIC_BLOCK_HASH
        self.assertNotEqual(original["block_hash"].lower(), conflicting_hash)
        forged_record = dict(original, block_hash=conflicting_hash)
        extracted = {
            "block": {
                "number": hex(SOURCE_HEIGHT),
                "hash": conflicting_hash,
                "parentHash": original["parent_hash"],
            },
            "block_record": forged_record,
            "transaction_records": [],
            "receipt_records": [],
            "block_gas": original["gas_used"],
        }
        with self.assertRaisesRegex(RuntimeError, "Conflicting block hash"):
            backfill_one_block(self.engine, SOURCE_HEIGHT, extracted, self.logger)

        with self.engine.connect() as conn:
            self.assertEqual(self.read_state(conn), before)
            hash_after = conn.execute(text("""
                SELECT block_hash FROM raw.blocks WHERE block_number = :height
            """), {"height": SOURCE_HEIGHT}).scalar_one()
            self.assertEqual(hash_after, original["block_hash"])


if __name__ == "__main__":
    unittest.main()
