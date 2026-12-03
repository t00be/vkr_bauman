"""Add receipt attributes, dimension details and indexes to the warehouse."""
import os
from pathlib import Path
from runpy import run_path

import psycopg2
from alembic import op

revision = "0018"
down_revision = "0017"


def source_rows(query):
    with psycopg2.connect(host="postgres",
                          dbname=os.environ.get("SOURCE_DB", "retail_source"),
                          user="postgres") as source, source.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


def upgrade():
    op.execute("""
        ALTER TABLE dwh.customers
            ADD COLUMN city text,
            ADD COLUMN loyalty_tier text,
            ADD COLUMN registered_at date,
            ADD COLUMN is_active boolean NOT NULL DEFAULT true;
        ALTER TABLE dwh.products
            ADD COLUMN sku text,
            ADD COLUMN category text,
            ADD COLUMN unit text,
            ADD COLUMN base_price numeric(14,2),
            ADD COLUMN vat_rate integer,
            ADD COLUMN is_active boolean NOT NULL DEFAULT true;
        ALTER TABLE dwh.payment_types
            ADD COLUMN payment_group text,
            ADD COLUMN provider text,
            ADD COLUMN is_bonus boolean NOT NULL DEFAULT false;
        ALTER TABLE dwh.stores
            ADD COLUMN region text,
            ADD COLUMN format text,
            ADD COLUMN timezone text,
            ADD COLUMN opened_at date,
            ADD COLUMN is_24h boolean NOT NULL DEFAULT false;
        ALTER TABLE dwh.sales
            ADD COLUMN receipt_type text,
            ADD COLUMN sales_channel text,
            ADD COLUMN order_type text,
            ADD COLUMN currency character(3) DEFAULT 'RUB',
            ADD COLUMN shift_no integer,
            ADD COLUMN register_no text,
            ADD COLUMN items_count integer,
            ADD COLUMN discount_amount numeric(14,2) DEFAULT 0,
            ADD COLUMN loyalty_accrued numeric(14,2) DEFAULT 0,
            ADD COLUMN loaded_at timestamp with time zone NOT NULL DEFAULT now();
        ALTER TABLE dwh.sale_items
            ADD COLUMN sku text,
            ADD COLUMN product_category text,
            ADD COLUMN line_amount numeric(14,2),
            ADD COLUMN discount_amount numeric(14,2) DEFAULT 0,
            ADD COLUMN vat_rate integer;
        ALTER TABLE dwh.sale_payments
            ADD COLUMN payment_group text,
            ADD COLUMN provider text,
            ADD COLUMN is_primary boolean NOT NULL DEFAULT true;
        ALTER TABLE staging.sales
            ADD COLUMN receipt_type text,
            ADD COLUMN sales_channel text,
            ADD COLUMN order_type text,
            ADD COLUMN items_count integer,
            ADD COLUMN discount_amount numeric(14,2),
            ADD COLUMN loyalty_accrued numeric(14,2);
        ALTER TABLE staging.sale_items
            ADD COLUMN sku text,
            ADD COLUMN line_amount numeric(14,2);
    """)

    stores = source_rows("""SELECT store_code,display_name,city,region,format,timezone,opened_at,is_24h
                            FROM source.stores""")
    customers = source_rows("""SELECT loyalty_code,city,loyalty_tier,registered_at,is_active,name
                               FROM source.customers""")
    products = source_rows("""SELECT sku,category,unit,base_price_kopecks,vat_rate,is_active,name
                              FROM source.products""")
    payments = source_rows("SELECT tender_code,payment_group,provider,is_bonus FROM source.payment_types")

    with op.get_bind().connection.cursor() as cur:
        cur.executemany("""UPDATE dwh.stores SET region=%s, format=%s, timezone=%s, opened_at=%s,
                                  is_24h=%s, name=%s, city=%s WHERE source_code=%s""",
                        [(region, fmt, tz, opened, is_24h, name, city, code)
                         for code, name, city, region, fmt, tz, opened, is_24h in stores])
        cur.executemany("""UPDATE dwh.customers SET city=%s, loyalty_tier=%s, registered_at=%s,
                                  is_active=%s, name=%s WHERE source_code=%s""",
                        [(city, tier, registered, active, name, code)
                         for code, city, tier, registered, active, name in customers])
        cur.executemany("""UPDATE dwh.products SET sku=%s, category=%s, unit=%s, base_price=%s,
                                  vat_rate=%s, is_active=%s, name=%s WHERE source_code=%s""",
                        [(sku, category, unit, (price or 0) / 100, vat, active, name, sku)
                         for sku, category, unit, price, vat, active, name in products])
        cur.executemany("""UPDATE dwh.payment_types SET payment_group=%s, provider=%s, is_bonus=%s
                           WHERE source_code=%s""",
                        [(group, provider, bonus, code) for code, group, provider, bonus in payments])
        cur.execute("""
            UPDATE dwh.sale_items i SET sku=p.sku, product_category=p.category, vat_rate=p.vat_rate,
                                        line_amount=i.quantity*i.unit_price, discount_amount=0
            FROM dwh.products p WHERE p.product_id=i.product_id;

            UPDATE dwh.sale_payments pay SET payment_group=t.payment_group, provider=t.provider
            FROM dwh.payment_types t WHERE t.payment_type_id=pay.payment_type_id;

            UPDATE dwh.sale_payments pay SET is_primary=false;
            UPDATE dwh.sale_payments pay SET is_primary=true
            FROM (SELECT DISTINCT ON (sale_id) sale_payment_id FROM dwh.sale_payments
                  ORDER BY sale_id, amount DESC, payment_type_id) AS biggest
            WHERE biggest.sale_payment_id=pay.sale_payment_id;

            UPDATE dwh.sales s SET
                receipt_type=CASE WHEN s.receipt_no LIKE 'VOID-%' THEN 'refund' ELSE 'sale' END,
                sales_channel=(ARRAY['counter', 'counter', 'counter', 'kiosk', 'mobile_app',
                                     'delivery_app'])[1 + abs(hashtext(s.receipt_no)) % 6],
                order_type=CASE WHEN abs(hashtext(s.receipt_no)) % 6 = 5 THEN 'delivery'
                                WHEN extract(hour from s.sold_at) < 16 THEN 'dine_in' ELSE 'takeaway' END,
                currency='RUB',
                shift_no=1 + 2 * (s.sold_at::date - DATE '2026-08-01') +
                         CASE WHEN extract(hour from s.sold_at) >= 16 THEN 1 ELSE 0 END,
                register_no=st.source_code || '-R' || (1 + abs(hashtext(s.receipt_no)) % 2),
                items_count=(SELECT count(*) FROM dwh.sale_items i WHERE i.sale_id=s.sale_id),
                discount_amount=0, loyalty_accrued=0, loaded_at=now()
            FROM dwh.stores st WHERE st.store_id=s.store_id;
        """)

    rebuild = run_path(str(Path(__file__).resolve().parents[1] / "pk_first" / "rebuild.py"))["rebuild"]
    rebuild("sales_demo",
            {"dwh.customers": "customer_id",
             "dwh.products": "product_id",
             "dwh.payment_types": "payment_type_id",
             "dwh.stores": "store_id",
             "dwh.sales": "sale_id",
             "dwh.sale_items": "sale_item_id",
             "dwh.sale_payments": "sale_payment_id",
             "staging.sales": "staging_sale_id",
             "staging.sale_items": "staging_item_id"},
            "dwh.sale_item_payment_allocations")


def downgrade():
    raise NotImplementedError("Restore a pre-migration backup to recover the previous schema")
