import logging
import sys

def setup_logging(level=logging.INFO):
    """Configure application logging with timestamps and severity."""

    logger = logging.getLogger("ethereum_pipeline")
    logger.setLevel(level)
    logger.propagate = False

    # Avoid duplicate handlers when setup is called repeatedly.
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)

        formatter = logging.Formatter(
            fmt=(
                "%(asctime)s | %(levelname)s | "
                "%(name)s | %(message)s"
            ),
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
