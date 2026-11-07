
import unittest

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.queries import (
    INSERT_BLOCK,
    INSERT_TRANSACTIONS,
    INSERT_RECEIPTS,
)


class TestQueries(unittest.TestCase):

    def test_insert_statements_exist(self):
        """Verify that all three SQL statements are importable."""

        self.assertIn("INSERT INTO raw.blocks", str(INSERT_BLOCK))
        self.assertIn(
            "INSERT INTO raw.transactions",
            str(INSERT_TRANSACTIONS),
        )
        self.assertIn(
            "INSERT INTO raw.receipts",
            str(INSERT_RECEIPTS),
        )

    def test_block_insert_with_rollback(self):
        """Execute an INSERT and roll it back."""

        engine = get_engine()

        try:
            with engine.connect() as conn:
                transaction = conn.begin()

                try:
                    record = {
                        "block_hash": "0x" + "c" * 64,
                        "block_number": 999999998,
                        "parent_hash": "0x" + "d" * 64,
                        "block_timestamp": "2026-11-01 00:00:00+00",
                        "gas_limit": 30000000,
                        "gas_used": 21000,
                        "base_fee_per_gas": 1000000000,
                    }

                    result = conn.execute(
                        INSERT_BLOCK,
                        record,
                    )

                    self.assertEqual(result.rowcount, 1)

                finally:
                    transaction.rollback()

        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
