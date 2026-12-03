"""Store dimension; source cashier details are kept in the POS database."""
from alembic import op

revision = "0009"
down_revision = "0008"


def upgrade():
    op.execute("""
        CREATE TABLE dwh.stores(store_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
          source_code text NOT NULL UNIQUE,name text NOT NULL,city text NOT NULL,
          created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now());
        CREATE TRIGGER audit_dates BEFORE UPDATE ON dwh.stores FOR EACH ROW EXECUTE FUNCTION dwh.keep_audit_dates();
        ALTER TABLE staging.sales ADD COLUMN store_id integer;
        ALTER TABLE dwh.sales ADD COLUMN store_id integer REFERENCES dwh.stores;
    """)


def downgrade():
    raise NotImplementedError("Preserve store history")
