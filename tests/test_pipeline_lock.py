import unittest

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.pipeline_lock import pipeline_lock

class TestPipelineLock(unittest.TestCase):

    def test_prevents_overlapping_runs(self):
        """A second process must not acquire an active lock."""

        engine = get_engine()

        try:
            with pipeline_lock(engine):
                with self.assertRaisesRegex(
                    RuntimeError,
                    "already running",
                ):
                    with pipeline_lock(engine):
                        pass

        finally:
            engine.dispose()

    def test_lock_released_after_success(self):
        """The lock can be reacquired after normal completion."""

        engine = get_engine()

        try:
            with pipeline_lock(engine):
                pass

            with pipeline_lock(engine):
                pass

        finally:
            engine.dispose()

    def test_lock_released_after_failure(self):
        """An application exception must not leave the lock held."""

        engine = get_engine()

        try:
            with self.assertRaisesRegex(
                ValueError,
                "Simulated failure",
            ):
                with pipeline_lock(engine):
                    raise ValueError("Simulated failure")

            with pipeline_lock(engine):
                pass

        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
