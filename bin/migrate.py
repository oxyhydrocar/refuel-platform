"""Apply db/schema.sql (idempotent). Runs as a pre-sync job on every deploy."""
import pathlib

import psycopg

from libs.refuel import config

sql = (pathlib.Path(__file__).resolve().parent.parent / "db" / "schema.sql").read_text()
with psycopg.connect(config.DATABASE_URL, autocommit=True) as conn:
    conn.execute(sql)
print("schema applied")
