import random
import time
import logging

logger = logging.getLogger("ethereum_pipeline.rpc")

import requests
from requests.exceptions import ConnectionError, Timeout


def rpc_call(session, rpc_url, method, params):
    """Execute an Ethereum JSON-RPC request with bounded retries."""

    max_attempts = 3

    payload = {
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
        "id": 1,
    }

    for attempt in range(1, max_attempts + 1):
        try:
            response = session.post(
                rpc_url,
                json=payload,
                timeout=30,
            )

            response.raise_for_status()

            data = response.json()

            if "error" in data:
                raise RuntimeError(
                    f"RPC error: {data['error']}"
                )

            if "result" not in data:
                raise RuntimeError(
                    "RPC response missing result"
                )

            return data["result"]

        except (ConnectionError, Timeout) as error:
            retryable_error = error

        except requests.HTTPError as error:
            status = error.response.status_code

            if status != 429 and not (500 <= status < 600):
                raise

            retryable_error = error

        if attempt == max_attempts:
            raise RuntimeError(
                f"RPC request failed after {max_attempts} attempts: "
                f"{method}"
            ) from retryable_error

        delay = 2 ** (attempt - 1) + random.uniform(0, 0.5)

        logger.warning(
            "RPC attempt %s failed for %s. Retrying in %.2fs",
            attempt,
            method,
            delay,
        )

        time.sleep(delay)
