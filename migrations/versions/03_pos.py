from alembic import op

revision = "0003"
down_revision = '0002'


def upgrade():
    op.get_bind().connection.cursor().execute(r"""ALTER TABLE source.customers ADD COLUMN IF NOT EXISTS loyalty_code text GENERATED ALWAYS AS ('L-' || customer_id::text) STORED;
ALTER TABLE source.products ADD COLUMN IF NOT EXISTS sku text GENERATED ALWAYS AS ('ST-' || product_id::text) STORED;
ALTER TABLE source.payment_types ADD COLUMN IF NOT EXISTS tender_code text GENERATED ALWAYS AS (
 CASE payment_type_id WHEN 20 THEN 'CARD' WHEN 21 THEN 'SBP' WHEN 22 THEN 'CASH' WHEN 23 THEN 'BONUS' ELSE 'OTHER-' || payment_type_id::text END) STORED;
ALTER TABLE dwh.customers ADD COLUMN IF NOT EXISTS source_code text UNIQUE;
ALTER TABLE dwh.products ADD COLUMN IF NOT EXISTS source_code text UNIQUE;
ALTER TABLE dwh.payment_types ADD COLUMN IF NOT EXISTS source_code text UNIQUE;
ALTER TABLE staging.sales ADD COLUMN IF NOT EXISTS receipt_no text;
ALTER TABLE dwh.sales ADD COLUMN IF NOT EXISTS receipt_no text UNIQUE;
CREATE SEQUENCE IF NOT EXISTS staging.receipt_id_seq START WITH 1000000;
UPDATE dwh.sales SET receipt_no='K01-' || sale_id::text
 WHERE receipt_no IS NULL AND (sale_id=1001 OR sale_id BETWEEN 10000 AND 10999);""")


def downgrade():
    raise NotImplementedError("Data migrations are forward-only")
