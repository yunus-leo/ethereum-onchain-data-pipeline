
import logging
import unittest
from unittest.mock import patch

from scripts.verify_canonical_chain import verify_canonical_range


LOGGER = logging.getLogger("ethereum_pipeline")


def sample_stored_blocks():
    return [
        {
            "block_number": 100,
            "block_hash": "0xblock100",
            "parent_hash": "0xblock99",
        },
        {
            "block_number": 101,
            "block_hash": "0xblock101",
            "parent_hash": "0xblock100",
        },
    ]


def sample_rpc_block(number, block_hash, parent_hash):
    return {
        "number": hex(number),
        "hash": block_hash,
        "parentHash": parent_hash,
    }


class TestCanonicalVerification(unittest.TestCase):

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_successful_canonical_range_verification(
        self, mock_load, mock_rpc
    ):
        mock_load.return_value = sample_stored_blocks()
        mock_rpc.side_effect = [
            sample_rpc_block(100, "0xblock100", "0xblock99"),
            sample_rpc_block(101, "0xblock101", "0xblock100"),
        ]

        result = verify_canonical_range(
            engine=object(),
            session=object(),
            rpc_url="https://example.invalid",
            start_block=100,
            end_block=101,
            finalized_height=200,
            logger=LOGGER,
        )

        self.assertEqual(result, 2)
        self.assertEqual(mock_rpc.call_count, 2)

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_missing_stored_block(
        self, mock_load, mock_rpc
    ):
        mock_load.return_value = [sample_stored_blocks()[0]]

        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 200, LOGGER
            )

        mock_rpc.assert_not_called()

    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_unfinalized_range(self, mock_load):
        with self.assertRaisesRegex(RuntimeError, "finalized"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 100, LOGGER
            )

        mock_load.assert_not_called()

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_broken_stored_chain(
        self, mock_load, mock_rpc
    ):
        blocks = sample_stored_blocks()
        blocks[1]["parent_hash"] = "0xwrong"

        mock_load.return_value = blocks

        with self.assertRaisesRegex(RuntimeError, "continuity"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 200, LOGGER
            )

        mock_rpc.assert_not_called()

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_canonical_hash_mismatch(
        self, mock_load, mock_rpc
    ):
        mock_load.return_value = sample_stored_blocks()
        mock_rpc.side_effect = [
            sample_rpc_block(100, "0xblock100", "0xblock99"),
            sample_rpc_block(101, "0xwrong", "0xblock100"),
        ]

        with self.assertRaisesRegex(RuntimeError, "hash mismatch"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 200, LOGGER
            )

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_canonical_parent_hash_mismatch(
        self, mock_load, mock_rpc
    ):
        mock_load.return_value = sample_stored_blocks()
        mock_rpc.side_effect = [
            sample_rpc_block(100, "0xblock100", "0xwrong"),
        ]

        with self.assertRaisesRegex(RuntimeError, "parent hash mismatch"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 200, LOGGER
            )

    @patch("scripts.verify_canonical_chain.rpc_call")
    @patch("scripts.verify_canonical_chain.load_stored_blocks")
    def test_rejects_unavailable_canonical_block(
        self, mock_load, mock_rpc
    ):
        mock_load.return_value = sample_stored_blocks()
        mock_rpc.return_value = None

        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            verify_canonical_range(
                object(), object(), "https://example.invalid",
                100, 101, 200, LOGGER
            )


if __name__ == "__main__":
    unittest.main()
