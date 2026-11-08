import unittest

def validate_counts(transaction_count, receipt_count, expected_gas, receipt_gas):
    """Evaluate the same completeness rules used by our SQL checker."""
    failures = []

    if transaction_count != receipt_count:
        failures.append("TRANSACTION_RECEIPT_MISMATCH")

    if expected_gas != receipt_gas:
        failures.append("GAS_MISMATCH")

    return failures


class TestBlockCompleteness(unittest.TestCase):

    def test_complete_block(self):
        self.assertEqual(
            validate_counts(314, 314, 25170569, 25170569),
            [],
        )

    def test_missing_receipts(self):
        self.assertIn(
            "TRANSACTION_RECEIPT_MISMATCH",
            validate_counts(314, 310, 25170569, 25000000),
        )

    def test_gas_mismatch(self):
        self.assertIn(
            "GAS_MISMATCH",
            validate_counts(314, 314, 25170569, 25000000),
        )

    def test_empty_block(self):
        self.assertEqual(
            validate_counts(0, 0, 0, 0),
            [],
        )


if __name__ == "__main__":
    unittest.main()
