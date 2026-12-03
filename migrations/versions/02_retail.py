from alembic import op

revision = "0002"
down_revision = '0001'


def upgrade():
    op.get_bind().connection.cursor().execute(r"""ALTER TABLE staging.sales ADD COLUMN IF NOT EXISTS sold_at timestamp, ADD COLUMN IF NOT EXISTS quantity integer DEFAULT 1, ADD COLUMN IF NOT EXISTS second_method integer, ADD COLUMN IF NOT EXISTS second_amount numeric;
ALTER TABLE dwh.sales ADD COLUMN IF NOT EXISTS sold_at timestamp, ADD COLUMN IF NOT EXISTS quantity integer DEFAULT 1;
CREATE TABLE IF NOT EXISTS dwh.sale_payments (
 sale_id bigint REFERENCES dwh.sales, payment_type_id integer REFERENCES dwh.payment_types,
 amount numeric NOT NULL CHECK(amount > 0), PRIMARY KEY(sale_id,payment_type_id)
);
INSERT INTO dwh.sale_payments SELECT sale_id,payment_type_id,amount FROM dwh.sales s WHERE NOT EXISTS (SELECT 1 FROM dwh.sale_payments p WHERE p.sale_id=s.sale_id);
INSERT INTO source.payment_types VALUES (20,'Карта'),(21,'СБП'),(22,'Наличные'),(23,'СберСпасибо') ON CONFLICT(payment_type_id) DO UPDATE SET name=excluded.name;
INSERT INTO source.customers SELECT i,'Покупатель '||i FROM generate_series(100,379) i ON CONFLICT DO NOTHING;
INSERT INTO source.products VALUES (100,'Блокнот'),(101,'Тетрадь'),(102,'Планер'),(103,'Набор ручек'),(104,'Маркер'),(105,'Папка'),(106,'Бумага А4'),(107,'Картридж'),(108,'Органайзер'),(109,'Пенал'),(110,'Скетчбук'),(111,'Карандаши') ON CONFLICT DO NOTHING;""")


def downgrade():
    raise NotImplementedError("Data migrations are forward-only")
