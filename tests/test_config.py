import unittest
from unittest.mock import patch

from ethereum_pipeline.config import get_rpc_max_workers

class TestRPCConfiguration(unittest.TestCase):

    def test_default_workers(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(get_rpc_max_workers(), 4)

    def test_valid_workers(self):
        with patch.dict(
            "os.environ",
            {"RPC_MAX_WORKERS": "2"},
        ):
            self.assertEqual(get_rpc_max_workers(), 2)

    def test_invalid_text(self):
        with patch.dict(
            "os.environ",
            {"RPC_MAX_WORKERS": "fast"},
        ):
            with self.assertRaises(ValueError):
                get_rpc_max_workers()

    def test_zero_workers(self):
        with patch.dict(
            "os.environ",
            {"RPC_MAX_WORKERS": "0"},
        ):
            with self.assertRaises(ValueError):
                get_rpc_max_workers()

    def test_above_limit(self):
        with patch.dict(
            "os.environ",
            {"RPC_MAX_WORKERS": "16"},
        ):
            with self.assertRaises(ValueError):
                get_rpc_max_workers()


if __name__ == "__main__":
    unittest.main()
