"""Move legacy source records after verifying their contents in the new database."""
import json
import os

import psycopg2
from alembic import op
from psycopg2.extras import Json, execute_values

revision = "0008"
down_revision = "0007"


def upgrade():
    warehouse = op.get_bind().connection.cursor()
    warehouse.execute("SELECT current_database()")
    target = os.environ.get("SOURCE_DB", "retail_source")
    if target in (warehouse.fetchone()[0], "airflow"):
        raise ValueError("A separate source database is required")
    # The warehouse audit trigger function stays with its own reference tables.
    warehouse.execute("ALTER FUNCTION source.keep_audit_dates() SET SCHEMA dwh")
    definitions = {"customers": "customer_id,name,created_at,updated_at",
                   "products": "product_id,name,created_at,updated_at",
                   "payment_types": "payment_type_id,name,created_at,updated_at",
                   "pos_receipts": "receipt_no,local_time,loyalty_code,basket,tenders"}
    with psycopg2.connect(host="postgres", user="postgres", dbname=target) as source:
        with source.cursor() as cur:
            for table, columns in definitions.items():
                warehouse.execute(f"LOCK TABLE source.{table} IN ACCESS EXCLUSIVE MODE")
                warehouse.execute(f"SELECT {columns} FROM source.{table} ORDER BY 1")
                original = warehouse.fetchall()
                if original:
                    rows = [tuple(Json(v) if isinstance(v, (dict, list)) else v for v in row) for row in original]
                    execute_values(cur,
                                   f"INSERT INTO source.{table} ({columns}) VALUES %s ON CONFLICT DO NOTHING",
                                   rows)
                    cur.execute(f"SELECT {columns} FROM source.{table} "
                                f"WHERE {columns.split(',')[0]} = ANY(%s) ORDER BY 1",
                                ([row[0] for row in original],))
                    if cur.fetchall() != original:
                        raise RuntimeError(f"Source verification failed for {table}")
                warehouse.execute(f"DROP TABLE source.{table}")
    warehouse.execute("DROP SCHEMA source")


def downgrade():
    raise NotImplementedError("Source and warehouse now evolve independently")
