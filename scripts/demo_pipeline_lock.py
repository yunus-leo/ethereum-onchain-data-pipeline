import time

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.pipeline_lock import pipeline_lock

engine = get_engine()

try:
    with pipeline_lock(engine):
        print("Pipeline lock acquired. Holding for 30 seconds.")
        time.sleep(30)
finally:
    engine.dispose()