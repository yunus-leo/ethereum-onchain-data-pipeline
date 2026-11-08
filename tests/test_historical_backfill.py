"""Fast, offline safety tests for historical backfill guards."""
import unittest

from scripts.backfill_blocks import (
    validate_backfill_range,
    verify_stored_block_hash,
    validate_neighbor_links,
)


class TestHistoricalBackfillGuards(unittest.TestCase):
    def test_valid_historical_range(self):
        validate_backfill_range(40, 42, 42, 100)

    def test_refuses_range_above_checkpoint(self):
        with self.assertRaisesRegex(RuntimeError, "checkpoint"):
            validate_backfill_range(40, 43, 42, 100)

    def test_refuses_unfinalized_block(self):
        with self.assertRaisesRegex(RuntimeError, "finalized"):
            validate_backfill_range(40, 42, 100, 41)

    def test_refuses_more_than_ten_blocks(self):
        with self.assertRaisesRegex(ValueError, "Maximum"):
            validate_backfill_range(1, 11, 100, 100)

    def test_rejects_conflicting_hash(self):
        with self.assertRaisesRegex(RuntimeError, "Conflicting"):
            verify_stored_block_hash(42, "0xabc", ["0xdef"])

    def test_accepts_same_hash(self):
        verify_stored_block_hash(42, "0xAbC", ["0xabc"])

    def test_rejects_broken_next_block_link(self):
        with self.assertRaisesRegex(RuntimeError, "continuity"):
            validate_neighbor_links(42, "0xabc", "0xprev", None, "0xdef")

    def test_accepts_matching_links(self):
        validate_neighbor_links(42, "0xabc", "0xprev", "0xprev", "0xabc")


if __name__ == "__main__":
    unittest.main()
