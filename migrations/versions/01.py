from alembic import op

revision = "0001"
down_revision = None


def upgrade():
    op.get_bind().connection.cursor().execute(r"""CREATE SCHEMA source;
CREATE SCHEMA staging;
CREATE SCHEMA dwh;
CREATE SCHEMA obs;
CREATE TABLE source.customers(customer_id integer PRIMARY KEY, name text NOT NULL);
CREATE TABLE source.products(product_id integer PRIMARY KEY, name text NOT NULL);
CREATE TABLE source.payment_types(payment_type_id integer PRIMARY KEY, name text NOT NULL);
INSERT INTO source.customers VALUES (1,'Demo customer');
INSERT INTO source.products VALUES (10,'Notebook');
INSERT INTO source.payment_types VALUES (20,'Card');
CREATE TABLE dwh.customers (LIKE source.customers INCLUDING ALL);
CREATE TABLE dwh.products (LIKE source.products INCLUDING ALL);
CREATE TABLE dwh.payment_types (LIKE source.payment_types INCLUDING ALL);
CREATE TABLE staging.sales(batch_id text NOT NULL,sale_id bigint,customer_id integer,product_id integer,payment_type_id integer,amount numeric);
CREATE TABLE dwh.sales(sale_id bigint PRIMARY KEY,customer_id integer NOT NULL REFERENCES dwh.customers,product_id integer NOT NULL REFERENCES dwh.products,payment_type_id integer NOT NULL REFERENCES dwh.payment_types,amount numeric NOT NULL);
CREATE TABLE obs.dq_results(batch_id text PRIMARY KEY,metrics jsonb NOT NULL);
CREATE TABLE obs.incidents(dag_id text,run_id text,task_id text,kind text NOT NULL,details text NOT NULL,PRIMARY KEY(dag_id,run_id,task_id));""")


def downgrade():
    raise NotImplementedError("Data migrations are forward-only")
