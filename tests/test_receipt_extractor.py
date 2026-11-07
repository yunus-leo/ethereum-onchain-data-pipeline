import unittest
from unittest.mock import patch

from ethereum_pipeline.receipt_extractor import (
    fetch_receipt,
    fetch_receipts_concurrently,
)


class TestReceiptExtractor(unittest.TestCase):

    def setUp(self):
        self.rpc_url = "https://example.invalid"
        self.transactions = [
            {"hash": "0xaaa"},
            {"hash": "0xbbb"},
            {"hash": "0xccc"},
        ]

    @patch("ethereum_pipeline.receipt_extractor.fetch_receipt")
    def test_preserves_transaction_order(self, mock_fetch):
        """Receipts must retain their transaction order."""

        def fake_fetch(tx_hash, rpc_url):
            return {"transactionHash": tx_hash}

        mock_fetch.side_effect = fake_fetch

        receipts = fetch_receipts_concurrently(
            self.transactions,
            self.rpc_url,
            max_workers=3,
        )

        self.assertEqual(
            [r["transactionHash"] for r in receipts],
            ["0xaaa", "0xbbb", "0xccc"],
        )

    @patch("ethereum_pipeline.receipt_extractor.fetch_receipt")
    def test_rpc_failure_propagates(self, mock_fetch):
        """An RPC failure must not be silently ignored."""

        mock_fetch.side_effect = RuntimeError("RPC unavailable")

        with self.assertRaisesRegex(RuntimeError, "RPC unavailable"):
            fetch_receipts_concurrently(
                self.transactions,
                self.rpc_url,
                max_workers=2,
            )

    def test_empty_transactions(self):
        """An empty block should return an empty receipt list."""

        receipts = fetch_receipts_concurrently(
            [],
            self.rpc_url,
        )

        self.assertEqual(receipts, [])

    def test_invalid_worker_count(self):
        """Zero workers must be rejected."""

        with self.assertRaises(ValueError):
            fetch_receipts_concurrently(
                self.transactions,
                self.rpc_url,
                max_workers=0,
            )

    @patch("ethereum_pipeline.receipt_extractor.rpc_call")
    def test_receipt_hash_validation(self, mock_rpc):
        """A receipt with the wrong hash must be rejected."""

        mock_rpc.return_value = {
            "transactionHash": "0xwrong",
        }

        with self.assertRaisesRegex(
            RuntimeError,
            "Receipt transaction hash mismatch",
        ):
            fetch_receipt("0xexpected", self.rpc_url)


if __name__ == "__main__":
    unittest.main()
