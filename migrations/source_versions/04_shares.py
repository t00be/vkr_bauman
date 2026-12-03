"""Read the proportional item quantities directly from the POS document."""
from alembic import op

revision = "src_0004"
down_revision = "src_0003"


def upgrade():
    op.execute("""
        CREATE VIEW source.receipt_item_payment_shares AS
        WITH parts AS (
            SELECT r.receipt_no,r.local_time,r.store_code,r.cashier_code,
                   i.line_no,i.item->>'sku' AS sku,(i.item->>'units')::integer AS units,
                   p.part->>'method' AS method,(p.part->>'kopecks')::bigint AS paid_kopecks,
                   p.part_no
            FROM source.pos_receipts r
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


def downgrade():
    op.execute("DROP VIEW source.receipt_item_payment_shares")
