from contextlib import contextmanager

import psycopg2


@contextmanager
def database(name="sales_demo"):
    conn = psycopg2.connect(host="postgres", dbname=name, user="postgres")
    try:
        with conn, conn.cursor() as cursor:
            yield cursor
    finally:
        conn.close()
