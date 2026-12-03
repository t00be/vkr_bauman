from pathlib import Path

from alembic import op


def rebuild(schema_name, tables, view):
    """Recreate the listed tables within the Alembic transaction."""
    root = Path(__file__).parent
    with op.get_bind().connection.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout = '15s'")
        cur.execute("LOCK TABLE " + ", ".join(tables) + " IN ACCESS EXCLUSIVE MODE")
        snapshots = []
        for table, key in tables.items():
            cur.execute("""SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum)
                           FROM pg_attribute WHERE attrelid=%s::regclass AND attnum>0
                           AND NOT attisdropped AND attgenerated=''""",
                        (table,))
            columns = cur.fetchone()[0]
            temp = "saved_" + table.replace(".", "_")
            cur.execute(f"CREATE TEMP TABLE {temp} ON COMMIT DROP AS SELECT * FROM {table}")
            cur.execute("SELECT pg_get_serial_sequence(%s,%s)", (table, key))
            sequence = cur.fetchone()[0]
            cur.execute(f"SELECT last_value,is_called FROM {sequence}")
            snapshots.append((table, key, temp, columns, sequence, *cur.fetchone()))

        cur.execute(f"DROP VIEW {view}")
        cur.execute("DROP TABLE " + ", ".join(tables))
        cur.execute((root / f"{schema_name}_pre-data.sql").read_text(encoding="utf8"))
        for table, key, temp, columns, sequence, value, called in snapshots:
            cur.execute(f"""INSERT INTO {table} ({columns}) OVERRIDING SYSTEM VALUE
                            SELECT {columns} FROM {temp}""")
            cur.execute("SELECT setval(%s,%s,%s)", (sequence, value, called))
        cur.execute((root / f"{schema_name}_post-data.sql").read_text(encoding="utf8"))

        for table, key, temp, columns, sequence, value, called in snapshots:
            cur.execute(f"""SELECT EXISTS (
                (SELECT to_jsonb(t) FROM {table} t EXCEPT ALL SELECT to_jsonb(t) FROM {temp} t)
                UNION ALL
                (SELECT to_jsonb(t) FROM {temp} t EXCEPT ALL SELECT to_jsonb(t) FROM {table} t)
            )""")
            if cur.fetchone()[0]:
                raise ValueError(f"Data verification failed for {table}")
            cur.execute(f"SELECT last_value,is_called FROM {sequence}")
            if cur.fetchone() != (value, called):
                raise ValueError(f"Identity verification failed for {table}")
