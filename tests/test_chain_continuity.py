
import unittest

from ethereum_pipeline.validation import validate_parent_hash


class TestChainContinuity(unittest.TestCase):

    def test_valid_parent_hash(self):
        result = validate_parent_hash(
            101,
            "0xabc123",
            "0xabc123",
        )
        self.assertTrue(result)

    def test_invalid_parent_hash(self):
        with self.assertRaises(RuntimeError):
            validate_parent_hash(
                101,
                "0xabc123",
                "0xdef456",
            )

    def test_missing_previous_block(self):
        with self.assertRaises(RuntimeError):
            validate_parent_hash(
                101,
                "0xabc123",
                None,
            )


if __name__ == "__main__":
    unittest.main()
