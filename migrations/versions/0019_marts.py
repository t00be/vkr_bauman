"""Add the analytical marts used by dashboard views of the Streamlit app."""
from alembic import op

revision = "0019"
down_revision = "0018"


def upgrade():
    op.execute("""
        CREATE VIEW dwh.v_sales_daily AS
        SELECT sold_at::date AS sales_date,
               sales_channel,
               count(*) AS receipts,
               sum(amount) AS revenue,
               round(avg(amount), 2) AS avg_check,
               coalesce(sum(items_count), 0) AS items
        FROM dwh.sales
        GROUP BY sold_at::date, sales_channel;

        CREATE VIEW dwh.v_store_performance AS
        SELECT st.store_id,
               st.name AS store,
               st.city,
               st.region,
               st.format,
               count(*) AS receipts,
               sum(s.amount) AS revenue,
               round(avg(s.amount), 2) AS avg_check,
               max(s.sold_at) AS last_sale_at
        FROM dwh.sales s
        JOIN dwh.stores st USING (store_id)
        GROUP BY st.store_id, st.name, st.city, st.region, st.format;
    """)


def downgrade():
    raise NotImplementedError("Restore a pre-migration backup to recover the previous schema")
