import unittest

from ethereum_pipeline.canonical_chain import (
    validate_canonical_block,
    validate_chain_continuity,
)


def sample_canonical_block(
    number=100,
    block_hash="0xblock100",
    parent_hash="0xblock99",
):
    return {
        "number": hex(number),
        "hash": block_hash,
        "parentHash": parent_hash,
    }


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
        {
            "block_number": 102,
            "block_hash": "0xblock102",
            "parent_hash": "0xblock101",
        },
    ]


class TestCanonicalBlockValidation(unittest.TestCase):

    def test_accepts_matching_canonical_block(self):
        result = validate_canonical_block(
            100,
            "0xBLOCK100",
            "0xPARENT99",
            sample_canonical_block(
                block_hash="0xblock100",
                parent_hash="0xparent99",
            ),
        )
        self.assertTrue(result)

    def test_rejects_canonical_hash_mismatch(self):
        with self.assertRaisesRegex(RuntimeError, "hash mismatch"):
            validate_canonical_block(
                100,
                "0xstored",
                "0xparent99",
                sample_canonical_block(),
            )

    def test_rejects_canonical_parent_hash_mismatch(self):
        with self.assertRaisesRegex(RuntimeError, "parent hash mismatch"):
            validate_canonical_block(
                100,
                "0xblock100",
                "0xwrongparent",
                sample_canonical_block(),
            )

    def test_rejects_missing_canonical_block(self):
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            validate_canonical_block(
                100,
                "0xblock100",
                "0xparent99",
                None,
            )

    def test_rejects_unexpected_block_number(self):
        with self.assertRaisesRegex(RuntimeError, "Unexpected"):
            validate_canonical_block(
                100,
                "0xblock100",
                "0xparent99",
                sample_canonical_block(number=101),
            )


class TestChainContinuity(unittest.TestCase):

    def test_accepts_contiguous_chain(self):
        result = validate_chain_continuity(sample_stored_blocks())
        self.assertTrue(result)

    def test_rejects_missing_block_height(self):
        blocks = sample_stored_blocks()
        blocks.pop(1)

        with self.assertRaisesRegex(RuntimeError, "gap"):
            validate_chain_continuity(blocks)

    def test_rejects_broken_parent_hash(self):
        blocks = sample_stored_blocks()
        blocks[1]["parent_hash"] = "0xwrong"

        with self.assertRaisesRegex(RuntimeError, "continuity"):
            validate_chain_continuity(blocks)

    def test_rejects_empty_block_list(self):
        with self.assertRaisesRegex(ValueError, "No blocks"):
            validate_chain_continuity([])


if __name__ == "__main__":
    unittest.main()
