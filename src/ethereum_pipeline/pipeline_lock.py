from contextlib import contextmanager
from sqlalchemy import text

# Unique lock key reserved for our Ethereum ingestion pipeline.
ETHEREUM_INGESTION_LOCK_ID = 26349001

@contextmanager
def pipeline_lock(engine):
    """Allow only one active Ethereum ingestion process."""

    # Hold this database connection for the entire pipeline run.
    with engine.connect() as conn:
        acquired = conn.execute(
            text("SELECT pg_try_advisory_lock(:lock_id)"),
            {"lock_id": ETHEREUM_INGESTION_LOCK_ID},
        ).scalar_one()

        # End the implicit transaction. The session-level lock
        # remains held until explicitly released.
        conn.commit()

        if not acquired:
            raise RuntimeError(
                "Another Ethereum ingestion process is already running"
            )

        try:
            yield

        finally:
            # Always release the lock, including when ingestion fails.
            try:
                released = conn.execute(
                    text("SELECT pg_advisory_unlock(:lock_id)"),
                    {"lock_id": ETHEREUM_INGESTION_LOCK_ID},
                ).scalar_one()

                conn.commit()

                if not released:
                    raise RuntimeError(
                        "Failed to release Ethereum ingestion lock"
                    )
            except Exception:
                conn.invalidate()
                raise
