"""Keep an unmodified register snapshot for each sales batch."""
from alembic import op

revision = "0012"
down_revision = "0011"


def upgrade():
    op.execute("""
        CREATE SCHEMA raw;
        CREATE TABLE raw.pos_receipts (
            raw_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            batch_id text NOT NULL,
            document jsonb NOT NULL,
            receipt_no text GENERATED ALWAYS AS (document->>'receipt_no') STORED NOT NULL,
            sold_at timestamp NOT NULL,
            loaded_at timestamptz NOT NULL DEFAULT now(),
            UNIQUE (batch_id,receipt_no)
        )
    """)


def downgrade():
    raise NotImplementedError("Preserve captured receipt history")
