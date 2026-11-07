import os

DEFAULT_RPC_MAX_WORKERS = 4
MAX_RPC_WORKERS_LIMIT = 8

def get_rpc_max_workers():
    """Read and validate the RPC concurrency setting."""

    raw_value = os.getenv(
        "RPC_MAX_WORKERS",
        str(DEFAULT_RPC_MAX_WORKERS),
    )

    try:
        workers = int(raw_value)
    except ValueError as error:
        raise ValueError(
            "RPC_MAX_WORKERS must be an integer"
        ) from error

    if not 1 <= workers <= MAX_RPC_WORKERS_LIMIT:
        raise ValueError(
            f"RPC_MAX_WORKERS must be between "
            f"1 and {MAX_RPC_WORKERS_LIMIT}"
        )

    return workers
