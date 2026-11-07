import unittest

from sqlalchemy import text

from ethereum_pipeline.database import get_engine


TEST_BLOCK_HASH = "0x" + "e" * 64
TEST_BLOCK_NUMBER = 999999997


class TestTransactionAtomicity(unittest.TestCase):

    def test_rollback_after_failure(self):
        """A failed database transaction must roll back its inserts."""

        engine = get_engine()

        try:
            with self.assertRaisesRegex(
                RuntimeError,
                "Simulated database failure",
            ):
                with engine.begin() as conn:
                    conn.execute(
                        text("""
                            INSERT INTO raw.blocks (
                                block_hash,
                                block_number,
                                parent_hash,
                                block_timestamp,
                                gas_limit,
                                gas_used,
                                base_fee_per_gas
                            )
                            VALUES (
                                :block_hash,
                                :block_number,
                                :parent_hash,
                                NOW(),
                                30000000,
                                21000,
                                1000000000
                            )
                        """),
                        {
                            "block_hash": TEST_BLOCK_HASH,
                            "block_number": TEST_BLOCK_NUMBER,
                            "parent_hash": "0x" + "f" * 64,
                        },
                    )

                    raise RuntimeError("Simulated database failure")

            with engine.connect() as conn:
                count = conn.execute(
                    text("""
                        SELECT COUNT(*)
                        FROM raw.blocks
                        WHERE block_hash = :block_hash
                    """),
                    {"block_hash": TEST_BLOCK_HASH},
                ).scalar_one()

            self.assertEqual(
                count,
                0,
                "Failed transaction left a block in PostgreSQL",
            )

        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
