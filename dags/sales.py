from pathlib import Path

import pendulum
import psycopg2
from psycopg2.extras import Json, execute_values
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.configuration import conf
from airflow.operators.python import PythonOperator
from airflow.utils.log.secrets_masker import redact
from vkr_failure_callback import MessengerFailureCallback
from dq_rules import run_rules
from retail_database import database

REFERENCES = {"customers": "customer_id", "products": "product_id", "payment_types": "payment_type_id"}
START = pendulum.datetime(2026, 1, 1, tz="UTC")


def refresh(table):
    key = REFERENCES[table]
    code = {"customers": "loyalty_code", "products": "sku", "payment_types": "tender_code"}[table]
    with database("retail_source") as source, database() as cur:
        if table == "customers":
            source.execute("""SELECT name,loyalty_code,customer_id,city,loyalty_tier,registered_at,is_active
                              FROM source.customers""")
            execute_values(cur,
                           """INSERT INTO dwh.customers (name,source_code,source_id,city,loyalty_tier,
                                                        registered_at,is_active) VALUES %s
                           ON CONFLICT (source_id) DO UPDATE SET name=excluded.name,
                               source_code=excluded.source_code, city=excluded.city,
                               loyalty_tier=excluded.loyalty_tier,
                               registered_at=excluded.registered_at, is_active=excluded.is_active
                           WHERE (dwh.customers.name,dwh.customers.source_code,dwh.customers.city,
                                  dwh.customers.loyalty_tier,dwh.customers.registered_at,
                                  dwh.customers.is_active) IS DISTINCT FROM
                                 (excluded.name,excluded.source_code,excluded.city,excluded.loyalty_tier,
                                  excluded.registered_at,excluded.is_active)""",
                           source.fetchall())
            return
        if table == "products":
            source.execute("""SELECT name,sku,category,unit,base_price_kopecks,vat_rate,is_active
                              FROM source.products ORDER BY product_id""")
            execute_values(cur,
                           """INSERT INTO dwh.products (name,source_code,sku,category,unit,base_price,
                                                       vat_rate,is_active) VALUES %s
                           ON CONFLICT (source_code) DO UPDATE SET name=excluded.name, sku=excluded.sku,
                               category=excluded.category, unit=excluded.unit,
                               base_price=excluded.base_price, vat_rate=excluded.vat_rate,
                               is_active=excluded.is_active
                           WHERE (dwh.products.name,dwh.products.sku,dwh.products.category,dwh.products.unit,
                                  dwh.products.base_price,dwh.products.vat_rate,dwh.products.is_active)
                             IS DISTINCT FROM (excluded.name,excluded.sku,excluded.category,excluded.unit,
                                               excluded.base_price,excluded.vat_rate,excluded.is_active)""",
                           [(name, sku, sku, category, unit, (price or 0) / 100, vat, active)
                            for name, sku, category, unit, price, vat, active in source.fetchall()])
            return
        source.execute("SELECT name,tender_code,payment_group,provider,is_bonus FROM source.payment_types")
        execute_values(cur,
                       """INSERT INTO dwh.payment_types (name,source_code,payment_group,provider,is_bonus)
                          VALUES %s
                       ON CONFLICT (source_code) DO UPDATE SET name=excluded.name,
                           payment_group=excluded.payment_group, provider=excluded.provider,
                           is_bonus=excluded.is_bonus
                       WHERE (dwh.payment_types.name,dwh.payment_types.payment_group,
                              dwh.payment_types.provider,dwh.payment_types.is_bonus) IS DISTINCT FROM
                             (excluded.name,excluded.payment_group,excluded.provider,excluded.is_bonus)""",
                       source.fetchall())


def incident(cur, ti, kind, details):
    cur.execute("""INSERT INTO obs.incidents (dag_id,run_id,task_id,kind,details) VALUES (%s,%s,%s,%s,%s)
                   ON CONFLICT (dag_id,run_id,task_id) DO UPDATE SET details=excluded.details""",
                (ti.dag_id, ti.run_id, ti.task_id, kind, details))


def refresh_stores():
    with database("retail_source") as source, database() as target:
        source.execute("""SELECT store_code,display_name,city,region,format,timezone,opened_at,is_24h,store_id
                          FROM source.stores ORDER BY store_code""")
        execute_values(target,
                       """INSERT INTO dwh.stores (source_code,name,city,region,format,timezone,
                                                 opened_at,is_24h,source_id) VALUES %s
                       ON CONFLICT(source_id) DO UPDATE SET name=excluded.name, city=excluded.city,
                           source_code=excluded.source_code, region=excluded.region,
                           format=excluded.format, timezone=excluded.timezone,
                           opened_at=excluded.opened_at, is_24h=excluded.is_24h
                       WHERE (dwh.stores.name,dwh.stores.city,dwh.stores.source_code,dwh.stores.region,
                              dwh.stores.format,dwh.stores.timezone,dwh.stores.opened_at,dwh.stores.is_24h)
                         IS DISTINCT FROM (excluded.name,excluded.city,excluded.source_code,excluded.region,
                                           excluded.format,excluded.timezone,excluded.opened_at,
                                           excluded.is_24h)""",
                       source.fetchall())


telegram_callback = MessengerFailureCallback()


def vkr_failure_callback(context):
    ti = context["ti"]
    error = context.get("exception")
    # This stand uses Airflow's default task log filename template.
    attempt = getattr(ti, "_try_number", None) or ti.try_number
    relative_log = (Path(f"dag_id={ti.dag_id}") / f"run_id={ti.run_id}"
                    / f"task_id={ti.task_id}" / f"attempt={attempt}.log")
    log_path = Path(conf.get("logging", "base_log_folder")) / relative_log
    try:
        with log_path.open("rb") as stream:
            stream.seek(max(0, stream.seek(0, 2) - 32768))
            tail = stream.read().decode("utf-8", errors="replace")
    except OSError:
        tail = ""
    dq_failure = ti.task_id == "check_sales" and isinstance(error, AirflowFailException)
    if dq_failure:
        reason = "Партия отклонена проверками качества. " + str(error)[:500]
    elif isinstance(error, psycopg2.errors.UndefinedTable):
        reason = "PostgreSQL не нашёл таблицу из запроса (42P01)."
    elif "PermissionError" in tail:
        reason = "Отказано в доступе при чтении источника"
    else:
        reason = f"Причина требует проверки. Исключение: {type(error).__name__ if error else 'unknown'}"
    details = f"{reason}\nЛог попытки: {relative_log}"
    if not dq_failure:
        try:
            with database() as cur:
                incident(cur, ti, "ETL_FAILURE", details)
        except psycopg2.Error:
            ti.log.error("Failed to record incident in sales_demo")
    ti.log.error("%s", details)
    message = reason
    if isinstance(error, BaseException):
        name = type(error).__name__
        prefix = f"{type(error).__module__}.{name}:"
        fallback = f"{name}: {error}".splitlines()[0]
        for line in reversed(tail.splitlines()):
            if line.startswith((prefix, f"{name}:")):
                message = line
                break
        else:
            message = fallback
    receipt = telegram_callback(context, redact(message)[:1000])
    if receipt:
        chat_id, message_id = receipt
        with database() as cur:
            cur.execute("""INSERT INTO obs.investigations (incident_id,try_number,chat_id,alert_message_id)
                           SELECT incident_id,%s,%s,%s FROM obs.incidents WHERE dag_id=%s AND run_id=%s AND task_id=%s
                           ON CONFLICT (incident_id,try_number) DO NOTHING""",
                        (attempt, chat_id, message_id, ti.dag_id, ti.run_id, ti.task_id))


def extract(dag_run, run_id, **_):
    scenario = dag_run.conf.get("scenario", "clean")
    with database("retail_source") as source, database() as cur:
        query = "SELECT to_jsonb(r)::text,local_time FROM source.pos_receipts r"
        if scenario == "retail":
            source.execute(query + " WHERE receipt_no NOT IN ('K01-1001','K01-2001')"
                                  " AND receipt_no NOT LIKE 'K01-30%'")
        elif scenario == "missing":
            source.execute("SELECT receipt_no FROM source.unavailable_register")
        elif scenario == "dirty":
            source.execute(query + " WHERE receipt_no LIKE 'K01-30%'")
        else:
            receipt = {"clean": "K01-1001", "bad": "K01-2001"}[scenario]
            source.execute(query + " WHERE receipt_no=%s", (receipt,))
        rows = source.fetchall()
        if not rows:
            raise ValueError("No source receipts for this batch")
        cur.execute("DELETE FROM raw.pos_receipts WHERE batch_id=%s", (run_id,))
        execute_values(cur,
                       """INSERT INTO raw.pos_receipts(batch_id,document,sold_at) VALUES %s""",
                       [(run_id, document, sold_at) for document, sold_at in rows])


def prepare_receipts(run_id, **_):
    with database() as cur:
        cur.execute("DELETE FROM staging.sales WHERE batch_id=%s", (run_id,))
        cur.execute("""INSERT INTO staging.sales(batch_id,sale_id,receipt_no,sold_at,store_id,customer_id,
                                                 receipt_type,sales_channel,order_type,items_count,amount,
                                                 discount_amount,loyalty_accrued)
            SELECT r.batch_id,coalesce(s.sale_id,nextval(pg_get_serial_sequence('dwh.sales','sale_id'))),
                   r.receipt_no,r.sold_at,st.store_id,c.customer_id,
                   r.document->>'receipt_type',r.document->>'sales_channel',r.document->>'order_type',
                   jsonb_array_length(r.document->'basket'),
                   (SELECT sum((i->>'units')::integer*(i->>'price_kopecks')::numeric)/100
                    FROM jsonb_array_elements(r.document->'basket') i)
                   - coalesce((r.document->>'discount_kopecks')::numeric,0)/100,
                   coalesce((r.document->>'discount_kopecks')::numeric,0)/100,
                   coalesce((r.document->>'loyalty_accrual_kopecks')::numeric,0)/100
            FROM raw.pos_receipts r LEFT JOIN dwh.sales s USING(receipt_no)
            LEFT JOIN dwh.customers c ON c.source_id=(r.document->>'customer_id')::integer
            LEFT JOIN dwh.stores st ON st.source_id=(r.document->>'store_id')::integer
            WHERE r.batch_id=%s AND r.document->>'receipt_status'='completed'""",
                    (run_id,))


def prepare_items(run_id, **_):
    with database() as cur:
        cur.execute("DELETE FROM staging.sale_items WHERE batch_id=%s", (run_id,))
        cur.execute("""INSERT INTO staging.sale_items(batch_id,sale_id,line_no,product_id,sku,quantity,
                                                      unit_price,line_amount,sold_at)
            SELECT s.batch_id,s.sale_id,i.line_no,p.product_id,i.item->>'sku',
                   (i.item->>'units')::integer,(i.item->>'price_kopecks')::numeric/100,
                   (i.item->>'units')::integer*(i.item->>'price_kopecks')::numeric/100,s.sold_at
            FROM staging.sales s JOIN raw.pos_receipts r USING(batch_id,receipt_no)
            CROSS JOIN LATERAL jsonb_array_elements(r.document->'basket') WITH ORDINALITY i(item,line_no)
            LEFT JOIN dwh.products p ON p.source_code=i.item->>'sku'
            WHERE s.batch_id=%s""",
                    (run_id,))


def prepare_payments(run_id, **_):
    with database() as cur:
        cur.execute("""UPDATE staging.sales s SET payment_type_id=coalesce(p.payment_type_id,-1),
            second_method=CASE WHEN jsonb_array_length(r.document->'tenders')>1 THEN coalesce(q.payment_type_id,-1) END,
            second_amount=(r.document->'tenders'->1->>'kopecks')::numeric/100,
            paid_total=CASE WHEN jsonb_array_length(r.document->'tenders') BETWEEN 1 AND 2 THEN
                (r.document->'tenders'->0->>'kopecks')::numeric/100 +
                coalesce((r.document->'tenders'->1->>'kopecks')::numeric/100,0) END
            FROM raw.pos_receipts r
            LEFT JOIN dwh.payment_types p ON p.source_code=r.document->'tenders'->0->>'method'
            LEFT JOIN dwh.payment_types q ON q.source_code=r.document->'tenders'->1->>'method'
            WHERE s.batch_id=%s AND r.batch_id=s.batch_id AND r.receipt_no=s.receipt_no""",
                    (run_id,))


def check_sales(ti, run_id, **_):
    with database() as cur:
        params = {"batch_id": run_id}
        cur.execute(Path("/opt/airflow/check.sql").read_text(), params)
        metrics = dict(zip((item.name for item in cur.description), cur.fetchone()))
        metrics.update(run_rules(cur, run_id))
        cur.execute("""INSERT INTO obs.dq_results (batch_id,metrics,first_sale_at,last_sale_at)
                       SELECT %s,%s,min(sold_at),max(sold_at) FROM staging.sales WHERE batch_id=%s
                       ON CONFLICT (batch_id) DO UPDATE SET metrics=excluded.metrics,
                       first_sale_at=excluded.first_sale_at,last_sale_at=excluded.last_sale_at,
                       checked_at=now()""",
                    (run_id, Json(metrics), run_id))
        if any(metrics.values()):
            incident(cur, ti, "DQ_VIOLATION", str(metrics))
    if any(metrics.values()):
        raise AirflowFailException(f"Batch rejected: {metrics}")


def publish_sales(run_id, **_):
    with database() as cur:
        cur.execute("""INSERT INTO dwh.sales (sale_id,receipt_no,sold_at,store_id,customer_id,receipt_type,
                                              sales_channel,order_type,currency,shift_no,register_no,
                                              items_count,amount,discount_amount,loyalty_accrued,loaded_at)
                    SELECT s.sale_id,s.receipt_no,s.sold_at,s.store_id,s.customer_id,s.receipt_type,
                           s.sales_channel,s.order_type,r.document->>'currency',
                           (r.document->>'shift_no')::integer,r.document->>'register_no',
                           s.items_count,s.amount,s.discount_amount,s.loyalty_accrued,now()
                    FROM staging.sales s JOIN raw.pos_receipts r
                      ON r.batch_id=s.batch_id AND r.receipt_no=s.receipt_no
                    WHERE s.batch_id=%s
                    ON CONFLICT (sale_id) DO UPDATE SET receipt_no=excluded.receipt_no,
                        sold_at=excluded.sold_at, store_id=excluded.store_id,
                        customer_id=excluded.customer_id, receipt_type=excluded.receipt_type,
                        sales_channel=excluded.sales_channel, order_type=excluded.order_type,
                        currency=excluded.currency, shift_no=excluded.shift_no,
                        register_no=excluded.register_no, items_count=excluded.items_count,
                        amount=excluded.amount, discount_amount=excluded.discount_amount,
                        loyalty_accrued=excluded.loyalty_accrued, loaded_at=excluded.loaded_at
                    WHERE (dwh.sales.receipt_no,dwh.sales.sold_at,dwh.sales.store_id,dwh.sales.customer_id,
                           dwh.sales.receipt_type,dwh.sales.sales_channel,dwh.sales.order_type,
                           dwh.sales.currency,dwh.sales.shift_no,dwh.sales.register_no,
                           dwh.sales.items_count,dwh.sales.amount,dwh.sales.discount_amount,
                           dwh.sales.loyalty_accrued)
                          IS DISTINCT FROM (excluded.receipt_no,excluded.sold_at,excluded.store_id,
                                            excluded.customer_id,excluded.receipt_type,
                                            excluded.sales_channel,excluded.order_type,
                                            excluded.currency,excluded.shift_no,excluded.register_no,
                                            excluded.items_count,excluded.amount,
                                            excluded.discount_amount,excluded.loyalty_accrued)""",
                    (run_id,))
        cur.execute("""DELETE FROM dwh.sale_items i USING staging.sales s
                    WHERE s.batch_id=%s AND s.sale_id=i.sale_id AND NOT EXISTS
                    (SELECT 1 FROM staging.sale_items n WHERE n.batch_id=s.batch_id
                     AND n.sale_id=i.sale_id AND n.line_no=i.line_no)""",
                    (run_id,))
        cur.execute("""DELETE FROM dwh.sale_payments p USING staging.sales s
                    WHERE s.batch_id=%s AND s.sale_id=p.sale_id AND
                    p.payment_type_id IS DISTINCT FROM s.payment_type_id AND
                    p.payment_type_id IS DISTINCT FROM s.second_method""",
                    (run_id,))
        cur.execute("""INSERT INTO dwh.sale_items (sale_id,line_no,product_id,sku,product_category,
                                                   quantity,unit_price,line_amount,vat_rate,sold_at)
                    SELECT i.sale_id,i.line_no,i.product_id,i.sku,p.category,i.quantity,i.unit_price,
                           i.line_amount,p.vat_rate,i.sold_at
                    FROM staging.sale_items i LEFT JOIN dwh.products p USING(product_id)
                    WHERE i.batch_id=%s
                    ON CONFLICT (sale_id,line_no) DO UPDATE SET product_id=excluded.product_id,
                        sku=excluded.sku, quantity=excluded.quantity, unit_price=excluded.unit_price,
                        line_amount=excluded.line_amount, sold_at=excluded.sold_at
                    WHERE (dwh.sale_items.product_id,dwh.sale_items.quantity,dwh.sale_items.unit_price,
                           dwh.sale_items.line_amount,dwh.sale_items.sold_at)
                          IS DISTINCT FROM (excluded.product_id,excluded.quantity,excluded.unit_price,
                                            excluded.line_amount,excluded.sold_at)""",
                    (run_id,))
        cur.execute("""INSERT INTO dwh.sale_payments (sale_id,payment_type_id,payment_group,provider,
                                                      is_primary,amount,sold_at)
                    SELECT s.sale_id,s.payment_type_id,t.payment_group,t.provider,
                           false,s.amount-coalesce(s.second_amount,0),s.sold_at
                    FROM staging.sales s LEFT JOIN dwh.payment_types t
                      ON t.payment_type_id=s.payment_type_id
                    WHERE s.batch_id=%s UNION ALL
                    SELECT s.sale_id,s.second_method,t.payment_group,t.provider,false,
                           s.second_amount,s.sold_at
                    FROM staging.sales s LEFT JOIN dwh.payment_types t
                      ON t.payment_type_id=s.second_method
                    WHERE s.batch_id=%s AND s.second_method IS NOT NULL
                    ON CONFLICT (sale_id,payment_type_id) DO UPDATE SET amount=excluded.amount,
                        payment_group=excluded.payment_group, provider=excluded.provider,
                        sold_at=excluded.sold_at
                    WHERE (dwh.sale_payments.amount,dwh.sale_payments.sold_at,
                           dwh.sale_payments.payment_group,dwh.sale_payments.provider)
                          IS DISTINCT FROM (excluded.amount,excluded.sold_at,
                                            excluded.payment_group,excluded.provider)""",
                    (run_id, run_id))
        cur.execute("""UPDATE dwh.sale_payments p SET is_primary=false
                    WHERE p.sale_id IN (SELECT sale_id FROM staging.sales WHERE batch_id=%s)""",
                    (run_id,))
        cur.execute("""UPDATE dwh.sale_payments p SET is_primary=true
                    FROM (SELECT DISTINCT ON (sale_id) sale_payment_id FROM dwh.sale_payments
                          WHERE sale_id IN (SELECT sale_id FROM staging.sales WHERE batch_id=%s)
                          ORDER BY sale_id, amount DESC, payment_type_id) AS biggest
                    WHERE p.sale_payment_id=biggest.sale_payment_id""",
                    (run_id,))


failure_args = {"on_failure_callback": vkr_failure_callback}

with DAG("load_references", start_date=START, schedule=None, catchup=False, default_args=failure_args) as refs:
    PythonOperator(task_id="load_stores", python_callable=refresh_stores)
    for name in REFERENCES:
        PythonOperator(task_id=f"load_{name}", python_callable=refresh, op_kwargs={"table": name})

with DAG("load_sales",
         start_date=START,
         schedule=None,
         catchup=False,
         max_active_runs=1,
         default_args=failure_args) as sales:
    get_sales = PythonOperator(task_id="extract_sales", python_callable=extract)
    check = PythonOperator(task_id="check_sales", python_callable=check_sales)
    publish = PythonOperator(task_id="publish_sales", python_callable=publish_sales)
    headers = PythonOperator(task_id="prepare_receipts", python_callable=prepare_receipts)
    items = PythonOperator(task_id="prepare_items", python_callable=prepare_items)
    payments = PythonOperator(task_id="prepare_payments", python_callable=prepare_payments)
    get_sales >> headers >> [items, payments]
    [items, payments] >> check >> publish
