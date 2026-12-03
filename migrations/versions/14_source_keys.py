"""Map numeric POS customer and store identifiers to independent warehouse keys."""
import os

import psycopg2
from alembic import op
from psycopg2.extras import execute_values

revision = "0014"
down_revision = "0013"


def upgrade():
    with psycopg2.connect(host="postgres",
                          dbname=os.environ.get("SOURCE_DB", "retail_source"),
                          user="postgres") as source:
        with source.cursor() as src, op.get_bind().connection.cursor() as dst:
            for table, key, code in (("stores", "store_id", "store_code"),
                                     ("customers", "customer_id", "loyalty_code")):
                dst.execute(f"ALTER TABLE dwh.{table} ADD COLUMN source_id integer UNIQUE")
                src.execute(f"SELECT {key},{code} FROM source.{table}")
                execute_values(dst,
                               f"""UPDATE dwh.{table} d SET source_id=m.id FROM (VALUES %s) m(id,code)
                                      WHERE d.source_code=m.code""",
                               src.fetchall())


def downgrade():
    raise NotImplementedError("Forward-only migration")
