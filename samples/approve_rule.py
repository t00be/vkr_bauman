"""Approve or reject a pending DQ rule proposal.

Usage inside the Airflow container:
  docker compose run --rm --no-deps airflow python /opt/airflow/samples/approve_rule.py approve 3
"""
import os
import sys

import psycopg2


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("approve", "reject"):
        raise SystemExit("Usage: python approve_rule.py <approve|reject> <rule_id>")
    status = {"approve": "approved", "reject": "rejected"}[sys.argv[1]]
    rule_id = int(sys.argv[2])
    with psycopg2.connect(host="postgres",
                          dbname="sales_demo",
                          user="postgres",
                          password=os.environ["PGPASSWORD"]) as connection, connection.cursor() as cursor:
        cursor.execute("""UPDATE obs.dq_rules
                          SET status=%s, approved_at=CASE WHEN %s='approved' THEN now() END
                          WHERE rule_id=%s AND status='pending'
                          RETURNING rule_id,asset,rule_type,column_name""",
                       (status, status, rule_id))
        row = cursor.fetchone()
    if not row:
        raise SystemExit(f"Правило {rule_id} не найдено или уже обработано")
    print(f"Правило {row[0]} ({row[1]} · {row[2]} · {row[3]}) переведено в статус {status}")


if __name__ == "__main__":
    main()
