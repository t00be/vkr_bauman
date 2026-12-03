"""Independent transactional source for the retail demo."""
from alembic import op

revision = "src_0001"
down_revision = None


def upgrade():
    op.execute("""
        CREATE SCHEMA source;
        CREATE TABLE source.customers(customer_id integer PRIMARY KEY,name text NOT NULL,
          loyalty_code text GENERATED ALWAYS AS ('L-' || customer_id::text) STORED UNIQUE);
        CREATE TABLE source.products(product_id integer PRIMARY KEY,name text NOT NULL,
          sku text GENERATED ALWAYS AS ('ST-' || product_id::text) STORED UNIQUE);
        CREATE TABLE source.payment_types(payment_type_id integer PRIMARY KEY,name text NOT NULL,
          tender_code text GENERATED ALWAYS AS (CASE payment_type_id WHEN 20 THEN 'CARD'
          WHEN 21 THEN 'SBP' WHEN 22 THEN 'CASH' WHEN 23 THEN 'BONUS'
          ELSE 'OTHER-' || payment_type_id::text END) STORED UNIQUE);
        CREATE FUNCTION source.touch_reference() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          NEW.created_at := OLD.created_at;
          IF NEW.name IS DISTINCT FROM OLD.name THEN NEW.updated_at := clock_timestamp();
          ELSE NEW.updated_at := OLD.updated_at; END IF;
          RETURN NEW;
        END $$;
        CREATE TABLE source.pos_receipts(receipt_no text PRIMARY KEY,local_time timestamp NOT NULL,
          loyalty_code text NOT NULL,basket jsonb NOT NULL CHECK(jsonb_typeof(basket)='array'),
          tenders jsonb NOT NULL CHECK(jsonb_typeof(tenders)='array'));
    """)
    for table in ("customers", "products", "payment_types"):
        op.execute(f"""ALTER TABLE source.{table} ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(),
                    ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();
                    CREATE TRIGGER audit_dates BEFORE UPDATE ON source.{table}
                    FOR EACH ROW EXECUTE FUNCTION source.touch_reference()""")


def downgrade():
    raise NotImplementedError("Contains retail source data")
