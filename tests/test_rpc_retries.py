
import ast
import random
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests


project_root = Path(__file__).resolve().parents[1]


class TestRPCRetries(unittest.TestCase):

    # Load only rpc_call() without running the ingestion pipeline
    def get_rpc_function(self):
        source_path = project_root / "scripts" / "load_block_data.py"
        source = source_path.read_text(encoding="utf-8")
        tree = ast.parse(source)

        rpc_node = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "rpc_call"
        )

        namespace = {
            "RPC_URL": "https://example.invalid",
            "time": time,
            "random": random,
            "ConnectionError": requests.exceptions.ConnectionError,
            "Timeout": requests.exceptions.Timeout,
            "requests": requests,
        }

        exec(
            compile(
                ast.Module(body=[rpc_node], type_ignores=[]),
                filename=str(source_path),
                mode="exec",
            ),
            namespace,
        )

        return namespace["rpc_call"]

    # Test 1: Two timeouts followed by success
    def test_retries_then_succeeds(self):
        mock_session = Mock()

        successful_response = Mock()
        successful_response.status_code = 200
        successful_response.json.return_value = {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"number": "0x1"},
        }

        mock_session.post.side_effect = [
            requests.exceptions.Timeout("Timeout 1"),
            requests.exceptions.Timeout("Timeout 2"),
            successful_response,
        ]

        rpc_call = self.get_rpc_function()

        with patch("time.sleep"):
            result = rpc_call(
                mock_session,
                "eth_getBlockByNumber",
                ["0x1", True],
            )

        self.assertEqual(result["number"], "0x1")
        self.assertEqual(mock_session.post.call_count, 3)

    # Test 2: Stop after three failed attempts
    def test_retry_exhaustion(self):
        mock_session = Mock()

        mock_session.post.side_effect = (
            requests.exceptions.Timeout("RPC timed out")
        )

        rpc_call = self.get_rpc_function()

        with patch("time.sleep"):
            with self.assertRaises(RuntimeError) as context:
                rpc_call(
                    mock_session,
                    "eth_getBlockByNumber",
                    ["0x1", True],
                )

        self.assertIn(
            "failed after 3 attempts",
            str(context.exception),
        )

        self.assertEqual(mock_session.post.call_count, 3)

    # Test 3: Permanent HTTP errors must not be retried
    def test_permanent_http_error(self):
        mock_session = Mock()

        response = requests.Response()
        response.status_code = 400
        response.url = "https://example.invalid"

        mock_session.post.return_value = response

        rpc_call = self.get_rpc_function()

        with patch("time.sleep") as mock_sleep:
            with self.assertRaises(requests.HTTPError):
                rpc_call(
                    mock_session,
                    "eth_getBlockByNumber",
                    ["0x1", True],
                )

        self.assertEqual(mock_session.post.call_count, 1)
        mock_sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
