import logging
import unittest
from unittest.mock import patch

from ethereum_pipeline.block_extraction import extract_block_records


LOGGER = logging.getLogger("ethereum_pipeline")


def sample_block(transactions=None, gas_used=21000):
    if transactions is None:
        transactions = [
            {
                "hash": "0xtx1", "transactionIndex": "0x0",
                "from": "0xsender", "to": "0xreceiver", "value": "0x0",
                "gas": "0x5208", "gasPrice": "0x64", "nonce": "0x1",
                "type": "0x2",
            }
        ]
    return {
        "number": "0x64", "hash": "0xblock100",
        "parentHash": "0xparent99", "timestamp": "0x6780",
        "gasLimit": "0x1c9c380", "gasUsed": hex(gas_used),
        "baseFeePerGas": "0xa", "transactions": transactions,
    }


def sample_receipt(gas_used=21000):
    return {
        "transactionHash": "0xtx1", "blockHash": "0xblock100",
        "blockNumber": "0x64", "status": "0x1",
        "gasUsed": hex(gas_used), "effectiveGasPrice": "0x64",
        "contractAddress": None,
    }


class TestBlockExtraction(unittest.TestCase):
    @patch("ethereum_pipeline.block_extraction.fetch_receipts_concurrently")
    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_valid_records(self, mock_rpc, mock_receipts):
        mock_rpc.return_value = sample_block()
        mock_receipts.return_value = [sample_receipt()]
        result = extract_block_records(100, object(), "https://example.invalid", 4, LOGGER)
        self.assertEqual(result["block_record"]["block_number"], 100)
        self.assertEqual(result["block_record"]["gas_used"], 21000)
        self.assertEqual(result["transaction_records"][0]["transaction_hash"], "0xtx1")
        self.assertEqual(result["receipt_records"][0]["gas_used"], 21000)
        mock_receipts.assert_called_once()

    @patch("ethereum_pipeline.block_extraction.fetch_receipts_concurrently")
    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_receipt_count_mismatch(self, mock_rpc, mock_receipts):
        mock_rpc.return_value = sample_block()
        mock_receipts.return_value = []
        with self.assertRaisesRegex(RuntimeError, "Transaction/receipt count mismatch"):
            extract_block_records(100, object(), "https://example.invalid", 4, LOGGER)

    @patch("ethereum_pipeline.block_extraction.fetch_receipts_concurrently")
    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_receipt_hash_mismatch(self, mock_rpc, mock_receipts):
        mock_rpc.return_value = sample_block()
        receipt = sample_receipt()
        receipt["transactionHash"] = "0xwrong"
        mock_receipts.return_value = [receipt]
        with self.assertRaisesRegex(RuntimeError, "Transaction hash mismatch"):
            extract_block_records(100, object(), "https://example.invalid", 4, LOGGER)

    @patch("ethereum_pipeline.block_extraction.fetch_receipts_concurrently")
    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_gas_reconciliation(self, mock_rpc, mock_receipts):
        mock_rpc.return_value = sample_block()
        mock_receipts.return_value = [sample_receipt(20000)]
        with self.assertRaisesRegex(RuntimeError, "Gas reconciliation failed"):
            extract_block_records(100, object(), "https://example.invalid", 4, LOGGER)

    @patch("ethereum_pipeline.block_extraction.fetch_receipts_concurrently")
    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_empty_block(self, mock_rpc, mock_receipts):
        mock_rpc.return_value = sample_block(transactions=[], gas_used=0)
        mock_receipts.return_value = []
        result = extract_block_records(100, object(), "https://example.invalid", 4, LOGGER)
        self.assertEqual(result["transaction_records"], [])
        self.assertEqual(result["receipt_records"], [])

    @patch("ethereum_pipeline.block_extraction.rpc_call")
    def test_unexpected_block_number(self, mock_rpc):
        mock_rpc.return_value = sample_block()
        with self.assertRaisesRegex(RuntimeError, "Unexpected block number"):
            extract_block_records(101, object(), "https://example.invalid", 4, LOGGER)
