"""Finish the receipt model and retain previously staged single-item sales."""
from alembic import op

revision = "0006"
down_revision = "0005"


def upgrade():
    op.execute("""
        INSERT INTO staging.sale_items(batch_id,sale_id,line_no,product_id,quantity,unit_price,sold_at)
        SELECT batch_id,sale_id,1,product_id,quantity,amount/nullif(quantity,0),sold_at
        FROM staging.sales WHERE product_id IS NOT NULL AND sale_id IS NOT NULL;
        ALTER TABLE staging.sales DROP COLUMN product_id, DROP COLUMN quantity;
        CREATE INDEX staging_sales_batch ON staging.sales(batch_id,sale_id);
        CREATE INDEX staging_items_batch ON staging.sale_items(batch_id,sale_id);
        ALTER TABLE dwh.sales DROP COLUMN payment_type_id;
        ALTER TABLE dwh.sales ADD CONSTRAINT receipt_timestamp CHECK(sold_at IS NOT NULL) NOT VALID;
        ALTER TABLE dwh.sale_items ADD CONSTRAINT item_timestamp CHECK(sold_at IS NOT NULL) NOT VALID;
        ALTER TABLE dwh.sale_payments ADD CONSTRAINT payment_timestamp CHECK(sold_at IS NOT NULL) NOT VALID;
    """)
    op.execute("""
        CREATE OR REPLACE FUNCTION source.keep_audit_dates() RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE ignored text[] := ARRAY['updated_at','created_at','loyalty_code','sku','tender_code'];
        BEGIN
          NEW.created_at := OLD.created_at;
          IF (to_jsonb(NEW) - ignored) IS DISTINCT FROM (to_jsonb(OLD) - ignored)
          THEN NEW.updated_at := clock_timestamp();
          ELSE NEW.updated_at := OLD.updated_at;
          END IF;
          RETURN NEW;
        END $$;
    """)


def downgrade():
    raise NotImplementedError("Restore the previous schema and data from a backup")
