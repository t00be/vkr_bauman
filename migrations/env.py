import os
from alembic import context
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

is_source = context.config.config_ini_section == "source_db"
database = (os.environ.get("SOURCE_DB", "retail_source") if is_source else os.environ.get("PGDATABASE", "sales_demo"))
if database == "airflow":
    raise ValueError("Application migrations target sales_demo. Airflow manages its own database.")
url = URL.create("postgresql+psycopg2",
                 username="postgres",
                 password=os.environ["PGPASSWORD"],
                 host="postgres",
                 database=database)
with create_engine(url).connect() as connection:
    context.configure(connection=connection, transaction_per_migration=True)
    with context.begin_transaction():
        context.run_migrations()
