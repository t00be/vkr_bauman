"""Add POS attributes, menu catalogue and directory details to the source database."""
from pathlib import Path
from runpy import run_path

from alembic import op

revision = "src_0008"
down_revision = "src_0007"


def upgrade():
    op.execute("""
        ALTER TABLE source.stores
            ADD COLUMN region text,
            ADD COLUMN format text,
            ADD COLUMN timezone text,
            ADD COLUMN opened_at date,
            ADD COLUMN is_24h boolean NOT NULL DEFAULT false;
        ALTER TABLE source.cashiers
            ADD COLUMN role text,
            ADD COLUMN hired_at date,
            ADD COLUMN is_active boolean NOT NULL DEFAULT true;
        ALTER TABLE source.customers
            ADD COLUMN city text,
            ADD COLUMN loyalty_tier text,
            ADD COLUMN loyalty_points integer NOT NULL DEFAULT 0,
            ADD COLUMN registered_at date,
            ADD COLUMN is_active boolean NOT NULL DEFAULT true;
        ALTER TABLE source.products
            ADD COLUMN category text,
            ADD COLUMN subcategory text,
            ADD COLUMN unit text NOT NULL DEFAULT 'шт',
            ADD COLUMN base_price_kopecks integer,
            ADD COLUMN vat_rate integer,
            ADD COLUMN is_active boolean NOT NULL DEFAULT true;
        ALTER TABLE source.payment_types
            ADD COLUMN payment_group text,
            ADD COLUMN provider text,
            ADD COLUMN is_bonus boolean NOT NULL DEFAULT false;
        ALTER TABLE source.pos_receipts
            ADD COLUMN receipt_type text NOT NULL DEFAULT 'sale',
            ADD COLUMN sales_channel text,
            ADD COLUMN order_type text,
            ADD COLUMN currency character(3) NOT NULL DEFAULT 'RUB',
            ADD COLUMN terminal_code text,
            ADD COLUMN discount_kopecks integer NOT NULL DEFAULT 0,
            ADD COLUMN loyalty_accrual_kopecks integer NOT NULL DEFAULT 0,
            ADD COLUMN prep_seconds integer;
    """)

    op.execute("""
        UPDATE source.stores SET
            region = CASE city WHEN 'Москва' THEN 'Москва' WHEN 'Тула' THEN 'Тульская область'
                               ELSE 'Рязанская область' END,
            format = CASE store_code WHEN 'M01' THEN 'freestanding' WHEN 'M02' THEN 'mall'
                                     WHEN 'T01' THEN 'mall' WHEN 'T02' THEN 'food_court'
                                     WHEN 'R01' THEN 'freestanding' ELSE 'mall' END,
            timezone = 'Europe/Moscow',
            opened_at = DATE '2016-01-01' + (store_id * 137),
            is_24h = store_code IN ('M01', 'R01');
        UPDATE source.stores SET display_name = CASE store_code
            WHEN 'M01' THEN 'БК Москва Тверская' WHEN 'M02' THEN 'БК Москва Арбат'
            WHEN 'T01' THEN 'БК Тула Ленинский' WHEN 'T02' THEN 'БК Тула Макси'
            WHEN 'R01' THEN 'БК Рязань Первомайский' ELSE 'БК Рязань Плаза' END;

        UPDATE source.cashiers SET
            role = CASE WHEN cashier_id % 4 = 0 THEN 'старший кассир' ELSE 'кассир' END,
            hired_at = DATE '2021-03-01' + (cashier_id * 53),
            is_active = cashier_id % 7 <> 0,
            display_name = 'Сотрудник ' || cashier_id;

        UPDATE source.customers SET
            city = CASE customer_id % 3 WHEN 0 THEN 'Москва' WHEN 1 THEN 'Тула' ELSE 'Рязань' END,
            loyalty_tier = CASE WHEN customer_id % 10 = 0 THEN 'Platinum'
                                WHEN customer_id % 4 = 0 THEN 'Gold' ELSE 'Silver' END,
            loyalty_points = 100 * (customer_id % 37),
            registered_at = DATE '2023-02-01' + (customer_id * 7) % 900,
            is_active = customer_id % 11 <> 0,
            name = 'Гость ' || lpad(customer_id::text, 4, '0');

        UPDATE source.products SET
            name = menu.name, category = menu.category, subcategory = menu.subcategory,
            base_price_kopecks = menu.price_kopecks, vat_rate = 20, unit = 'шт', is_active = true
        FROM (VALUES
            ('ST-10', 'Мороженое ванильное', 'desserts', 'десерты', 8900),
            ('ST-100', 'Воппер', 'burgers', 'говядина', 35900),
            ('ST-101', 'Воппер Джуниор', 'burgers', 'говядина', 25900),
            ('ST-102', 'Чизбургер', 'burgers', 'говядина', 17900),
            ('ST-103', 'Гамбургер', 'burgers', 'говядина', 12900),
            ('ST-104', 'Чикен Бургер', 'chicken', 'курица', 23900),
            ('ST-105', 'Наггетсы 6 шт', 'chicken', 'курица', 19900),
            ('ST-106', 'Картофель фри', 'snacks', 'картофель', 11900),
            ('ST-107', 'Кола 0,5', 'drinks', 'напитки', 15900),
            ('ST-108', 'Айс Латте', 'drinks', 'кофе', 21900),
            ('ST-109', 'Мороженое', 'desserts', 'десерты', 8900),
            ('ST-110', 'Соус сырный', 'sauces', 'соусы', 3900),
            ('ST-111', 'Комбо Воппер', 'combos', 'комбо', 54900)
        ) AS menu(sku, name, category, subcategory, price_kopecks)
        WHERE source.products.sku = menu.sku;

        UPDATE source.payment_types SET
            payment_group = CASE tender_code WHEN 'CARD' THEN 'card' WHEN 'SBP' THEN 'wallet'
                                             WHEN 'CASH' THEN 'cash' WHEN 'BONUS' THEN 'bonus' END,
            provider = CASE tender_code WHEN 'CARD' THEN 'Сбербанк' WHEN 'SBP' THEN 'НСПК'
                                        WHEN 'CASH' THEN 'Терминал' WHEN 'BONUS' THEN 'Программа лояльности' END,
            is_bonus = tender_code = 'BONUS',
            name = CASE tender_code WHEN 'CARD' THEN 'Банковская карта' WHEN 'SBP' THEN 'СБП'
                                    WHEN 'CASH' THEN 'Наличные' WHEN 'BONUS' THEN 'Бонусы'
                                    ELSE 'Неизвестный способ' END;
    """)

    op.execute("""
        UPDATE source.pos_receipts r SET
            receipt_type = CASE WHEN r.receipt_no LIKE 'VOID-%' THEN 'refund' ELSE 'sale' END,
            sales_channel = (ARRAY['counter', 'counter', 'counter', 'kiosk', 'mobile_app',
                                   'delivery_app'])[1 + abs(hashtext(r.receipt_no)) % 6],
            order_type = CASE WHEN abs(hashtext(r.receipt_no)) % 6 = 5 THEN 'delivery'
                              WHEN extract(hour from r.local_time) < 16 THEN 'dine_in' ELSE 'takeaway' END,
            terminal_code = r.register_no || '-T' || (1 + r.fiscal_document_no % 2),
            discount_kopecks = 0,
            loyalty_accrual_kopecks = CASE WHEN abs(hashtext(r.receipt_no)) % 5 = 0
                                           THEN (v.total * 5)::integer ELSE 0 END,
            prep_seconds = CASE WHEN abs(hashtext(r.receipt_no)) % 6 = 5
                                THEN 300 + abs(hashtext(r.receipt_no)) % 900
                                WHEN extract(hour from r.local_time) < 16
                                THEN 120 + abs(hashtext(r.receipt_no)) % 420 END
        FROM (SELECT p.receipt_no, sum((part->>'kopecks')::numeric) AS total
              FROM source.pos_receipts p, jsonb_array_elements(p.tenders) AS part
              GROUP BY p.receipt_no) AS v
        WHERE r.receipt_no = v.receipt_no;
    """)

    rebuild = run_path(str(Path(__file__).resolve().parents[1] / "pk_first" / "rebuild.py"))["rebuild"]
    rebuild("retail_source",
            {"source.stores": "store_id",
             "source.cashiers": "cashier_id",
             "source.customers": "customer_id",
             "source.products": "product_id",
             "source.payment_types": "payment_type_id",
             "source.pos_receipts": "receipt_id"},
            "source.receipt_item_payment_shares")


def downgrade():
    raise NotImplementedError("Restore a pre-migration backup to recover the previous schema")
