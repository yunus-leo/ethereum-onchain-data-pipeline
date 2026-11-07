import unittest
from unittest.mock import Mock, patch

import requests

from ethereum_pipeline.rpc import rpc_call


class TestRPCRetries(unittest.TestCase):

    def setUp(self):
        self.rpc_url = "https://example.invalid"
        self.method = "eth_getBlockByNumber"
        self.params = ["0x1", True]

    def test_retries_then_succeeds(self):
        """Two timeouts followed by a successful response."""

        session = Mock()

        response = Mock()
        response.status_code = 200
        response.json.return_value = {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {"number": "0x1"},
        }

        session.post.side_effect = [
            requests.exceptions.Timeout("Timeout 1"),
            requests.exceptions.Timeout("Timeout 2"),
            response,
        ]

        with patch("ethereum_pipeline.rpc.time.sleep"):
            result = rpc_call(
                session,
                self.rpc_url,
                self.method,
                self.params,
            )

        self.assertEqual(result["number"], "0x1")
        self.assertEqual(session.post.call_count, 3)

    def test_retry_exhaustion(self):
        """Stop after three failed attempts."""

        session = Mock()
        session.post.side_effect = requests.exceptions.Timeout(
            "RPC timed out"
        )

        with patch("ethereum_pipeline.rpc.time.sleep"):
            with self.assertRaises(RuntimeError) as context:
                rpc_call(
                    session,
                    self.rpc_url,
                    self.method,
                    self.params,
                )

        self.assertIn(
            "failed after 3 attempts",
            str(context.exception),
        )
        self.assertEqual(session.post.call_count, 3)

    def test_permanent_http_error(self):
        """HTTP 400 must fail immediately without retrying."""

        session = Mock()

        response = requests.Response()
        response.status_code = 400
        response.url = self.rpc_url

        session.post.return_value = response

        with patch("ethereum_pipeline.rpc.time.sleep") as mock_sleep:
            with self.assertRaises(requests.HTTPError):
                rpc_call(
                    session,
                    self.rpc_url,
                    self.method,
                    self.params,
                )

        self.assertEqual(session.post.call_count, 1)
        mock_sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
