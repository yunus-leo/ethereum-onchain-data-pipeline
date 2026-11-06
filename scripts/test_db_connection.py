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

engine = create_engine(
    db_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)


with engine.connect() as conn:
    result = conn.execute(
        text("""
            SELECT
                current_database() AS database_name,
                current_user AS database_user,
                COUNT(*) AS raw_table_count
            FROM information_schema.tables
            WHERE table_schema = 'raw'
              AND table_type = 'BASE TABLE'
        """)
    )

    row = result.one()

    print("Database:", row.database_name)
    print("User:", row.database_user)
    print("Raw Tables:", row.raw_table_count)

engine.dispose()