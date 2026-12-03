"""Attribute item quantities to tenders for reporting, preserving physical units."""
from alembic import op

revision = "0010"
down_revision = "0009"


def upgrade():
    op.execute("""
        CREATE VIEW dwh.sale_item_payment_allocations AS
        WITH shares AS (
            SELECT s.sale_id, s.sold_at, s.store_id, i.line_no, i.product_id,
                   i.quantity, p.payment_type_id, p.amount / s.amount AS payment_share,
                   round(i.quantity * p.amount / s.amount, 6) AS rounded_qty,
                   row_number() OVER (
                       PARTITION BY i.sale_id, i.line_no
                       ORDER BY p.amount DESC, p.payment_type_id
                   ) AS largest_first
            FROM dwh.sales s
            JOIN dwh.sale_items i USING (sale_id)
            JOIN dwh.sale_payments p USING (sale_id)
        )
        SELECT sale_id, sold_at, store_id, line_no, product_id, payment_type_id,
               payment_share,
               CASE WHEN largest_first = 1 THEN quantity - coalesce(
                   sum(rounded_qty) FILTER (WHERE largest_first > 1)
                   OVER (PARTITION BY sale_id,line_no), 0)
               ELSE rounded_qty END AS allocated_quantity
        FROM shares
    """)
    op.execute("""COMMENT ON COLUMN dwh.sale_item_payment_allocations.allocated_quantity
        IS 'Расчётная доля количества позиции по сумме оплаты чека. Остаток округления отнесён на крупнейшую оплату.'""")


def downgrade():
    op.execute("DROP VIEW dwh.sale_item_payment_allocations")
