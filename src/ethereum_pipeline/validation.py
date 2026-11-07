def validate_parent_hash(block_number, parent_hash, previous_hash):
    """Verify that a block references its expected predecessor."""

    if previous_hash is None:
        raise RuntimeError(
            f"Missing previous block {block_number - 1}"
        )

    if parent_hash.lower() != previous_hash.lower():
        raise RuntimeError(
            f"Chain continuity failed at block {block_number}"
        )

    return True