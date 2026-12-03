"""Keep source reference codes in their owning directories."""
from alembic import op

revision = "src_0007"
down_revision = "src_0006"


def upgrade():
    op.execute("""
        CREATE OR REPLACE VIEW source.receipt_item_payment_shares AS
        WITH parts AS (
            SELECT r.receipt_no,r.local_time,s.store_code,c.cashier_code,
                   i.line_no,i.item->>'sku' AS sku,(i.item->>'units')::integer AS units,
                   p.part->>'method' AS method,(p.part->>'kopecks')::bigint AS paid_kopecks,
                   p.part_no
            FROM source.pos_receipts r
            JOIN source.stores s USING(store_id)
            JOIN source.cashiers c ON c.cashier_id=r.cashier_id
            CROSS JOIN LATERAL jsonb_array_elements(r.basket)
                WITH ORDINALITY AS i(item,line_no)
            CROSS JOIN LATERAL jsonb_array_elements(r.tenders)
                WITH ORDINALITY AS p(part,part_no)
            WHERE r.receipt_status='completed'
        ), weights AS (
            SELECT *,sum(paid_kopecks) OVER (PARTITION BY receipt_no,line_no) AS total_paid,
                   row_number() OVER (PARTITION BY receipt_no,line_no
                                      ORDER BY paid_kopecks DESC,part_no) AS largest_first
            FROM parts
        ), shares AS (
            SELECT *,paid_kopecks / nullif(total_paid,0) AS payment_share,
                   round(units*paid_kopecks::numeric / nullif(total_paid,0),6) AS qty
            FROM weights
        )
        SELECT receipt_no,local_time,store_code,cashier_code,line_no,sku,units,method,
               paid_kopecks,payment_share,
               CASE WHEN total_paid<=0 THEN NULL WHEN largest_first=1 THEN units-coalesce(
                   sum(qty) FILTER (WHERE largest_first>1) OVER (PARTITION BY receipt_no,line_no),0)
               ELSE qty END AS allocated_quantity
        FROM shares
    """)
    op.execute("""
        ALTER TABLE source.pos_receipts ADD COLUMN customer_id integer REFERENCES source.customers;
        UPDATE source.pos_receipts r SET customer_id=c.customer_id
          FROM source.customers c WHERE c.loyalty_code=r.loyalty_code;
        ALTER TABLE source.pos_receipts ALTER COLUMN customer_id SET NOT NULL;
        DROP TRIGGER sync_store ON source.pos_receipts;
        DROP TRIGGER sync_store ON source.cashiers;
        DROP FUNCTION source.store_snapshot();
        ALTER TABLE source.pos_receipts DROP COLUMN store_code, DROP COLUMN cashier_code, DROP COLUMN loyalty_code;
        ALTER TABLE source.cashiers DROP COLUMN store_code;
        ALTER TABLE source.pos_receipts ADD FOREIGN KEY(store_id) REFERENCES source.stores(store_id);
    """)


def downgrade():
    raise NotImplementedError("Forward-only migration")
