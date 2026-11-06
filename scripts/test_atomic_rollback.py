import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

load_dotenv()

db_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host=os.environ["DB_HOST"],
    port=int(os.environ["DB_PORT"]),
    database=os.environ["DB_NAME"],
)

engine = create_engine(db_url, pool_pre_ping=True)

test_hash = "0x" + "a" * 64

try:
    try:
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO raw.blocks (
                        block_hash,
                        block_number,
                        parent_hash,
                        block_timestamp,
                        gas_limit,
                        gas_used
                    )
                    VALUES (
                        :block_hash,
                        :block_number,
                        :parent_hash,
                        NOW(),
                        30000000,
                        21000
                    )
                """),
                {
                    "block_hash": test_hash,
                    "block_number": 999999999,
                    "parent_hash": "0x" + "b" * 64,
                },
            )

            print("Test record inserted inside transaction")

            # Simulate a pipeline failure before commit
            raise RuntimeError("Simulated ingestion failure")

    except RuntimeError as error:
        print("Caught expected error:", error)

    # Check whether PostgreSQL rolled back the insert
    with engine.connect() as conn:
        count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM raw.blocks
                WHERE block_hash = :block_hash
            """),
            {"block_hash": test_hash},
        ).scalar_one()

    print("Records remaining after failure:", count)

    assert count == 0, "Rollback failed!"
    print("Atomic rollback: PASSED")

finally:
    engine.dispose()
