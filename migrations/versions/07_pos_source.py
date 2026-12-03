"""Store the POS receipt in its original document format."""
from alembic import op

revision = "0007"
down_revision = "0006"


def upgrade():
    op.execute("""
        CREATE TABLE source.pos_receipts (
            receipt_no text PRIMARY KEY,
            local_time timestamp NOT NULL,
            loyalty_code text NOT NULL,
            basket jsonb NOT NULL CHECK(jsonb_typeof(basket)='array'),
            tenders jsonb NOT NULL CHECK(jsonb_typeof(tenders)='array')
        );
    """)


def downgrade():
    raise NotImplementedError("Contains source sales")
