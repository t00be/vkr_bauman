from alembic import op

revision = "0004"
down_revision = '0003'


def upgrade():
    op.get_bind().connection.cursor().execute(r"""CREATE TABLE staging.sale_items (
 batch_id text NOT NULL,sale_id bigint NOT NULL,line_no integer NOT NULL,
 product_id integer,quantity integer,unit_price numeric(14,2)
);
CREATE TABLE dwh.sale_items (
 sale_id bigint REFERENCES dwh.sales,line_no integer,product_id integer NOT NULL REFERENCES dwh.products,
 quantity integer NOT NULL CHECK(quantity>0),unit_price numeric(14,2) NOT NULL CHECK(unit_price>0),
 PRIMARY KEY(sale_id,line_no)
);
INSERT INTO dwh.sale_items SELECT sale_id,1,product_id,quantity,amount/quantity FROM dwh.sales;
ALTER TABLE dwh.sales DROP COLUMN product_id,DROP COLUMN quantity;
ALTER TABLE staging.sales ADD COLUMN paid_total numeric;""")


def downgrade():
    raise NotImplementedError("Data migrations are forward-only")
