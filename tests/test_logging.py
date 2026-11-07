import io
import logging
import unittest
from unittest.mock import patch

from ethereum_pipeline.logging_config import setup_logging


class TestLoggingConfiguration(unittest.TestCase):

    def setUp(self):
        self.logger = logging.getLogger("ethereum_pipeline")
        self.original_handlers = self.logger.handlers[:]
        self.original_level = self.logger.level
        self.original_propagate = self.logger.propagate

        self.logger.handlers = []

    def tearDown(self):
        for handler in self.logger.handlers:
            handler.close()

        self.logger.handlers = self.original_handlers
        self.logger.setLevel(self.original_level)
        self.logger.propagate = self.original_propagate

    def test_info_message_format(self):
        """Verify that log messages contain key fields."""

        output = io.StringIO()

        with patch("sys.stdout", output):
            logger = setup_logging()
            logger.info("Processing block 26349041")

        log_message = output.getvalue()

        self.assertIn("INFO", log_message)
        self.assertIn("ethereum_pipeline", log_message)
        self.assertIn("Processing block 26349041", log_message)

    def test_no_duplicate_handlers(self):
        """Calling setup_logging twice must not add handlers."""

        with patch("sys.stdout", io.StringIO()):
            logger = setup_logging()
            initial_handler_count = len(logger.handlers)

            setup_logging()

        self.assertEqual(initial_handler_count, 1)
        self.assertEqual(len(logger.handlers), 1)

    def test_warning_message(self):
        """Verify that warning messages are emitted."""

        output = io.StringIO()

        with patch("sys.stdout", output):
            logger = setup_logging()
            logger.warning("Temporary RPC failure")

        self.assertIn("WARNING", output.getvalue())
        self.assertIn("Temporary RPC failure", output.getvalue())


if __name__ == "__main__":
    unittest.main()
