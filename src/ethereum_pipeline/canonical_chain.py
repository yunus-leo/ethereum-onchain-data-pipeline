
"""Validation utilities for comparing stored blocks with Ethereum's canonical chain."""


def validate_canonical_block(
    block_number,
    stored_hash,
    stored_parent_hash,
    canonical_block,
):
    """Compare a stored block with the corresponding canonical RPC block."""

    if not isinstance(canonical_block, dict):
        raise RuntimeError(
            f"Canonical RPC block {block_number} is unavailable"
        )

    try:
        canonical_number = int(canonical_block["number"], 16)
    except (KeyError, TypeError, ValueError):
        raise RuntimeError(
            f"Invalid canonical block number at height {block_number}"
        )

    if canonical_number != block_number:
        raise RuntimeError(
            f"Unexpected canonical block number at height {block_number}"
        )

    canonical_hash = canonical_block.get("hash")
    canonical_parent_hash = canonical_block.get("parentHash")

    if not isinstance(canonical_hash, str) or not canonical_hash:
        raise RuntimeError(
            f"Missing canonical block hash at height {block_number}"
        )

    if not isinstance(canonical_parent_hash, str) or not canonical_parent_hash:
        raise RuntimeError(
            f"Missing canonical parent hash at height {block_number}"
        )

    if stored_hash.lower() != canonical_hash.lower():
        raise RuntimeError(
            f"Canonical block hash mismatch at height {block_number}"
        )

    if stored_parent_hash.lower() != canonical_parent_hash.lower():
        raise RuntimeError(
            f"Canonical parent hash mismatch at height {block_number}"
        )

    return True


def validate_chain_continuity(blocks, source="stored"):
    """Verify consecutive block heights and parent-hash relationships."""

    if not blocks:
        raise ValueError("No blocks supplied for chain verification")

    previous_block = None

    for block in blocks:
        block_number = block["block_number"]
        block_hash = block["block_hash"]
        parent_hash = block["parent_hash"]

        if previous_block is not None:
            previous_number = previous_block["block_number"]
            previous_hash = previous_block["block_hash"]

            if block_number != previous_number + 1:
                raise RuntimeError(
                    f"{source} block range has a gap between "
                    f"{previous_number} and {block_number}"
                )

            if parent_hash.lower() != previous_hash.lower():
                raise RuntimeError(
                    f"{source} chain continuity failed at block "
                    f"{block_number}"
                )

        previous_block = block

    return True
