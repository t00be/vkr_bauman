-- PostgreSQL, параметр batch_id передаётся драйвером psycopg.
-- Результат каждой проверки — количество затронутых строк партии.
WITH batch AS (
    SELECT s.*, r.document,
           count(*) OVER (PARTITION BY s.sale_id) AS sale_count
    FROM staging.sales AS s
    LEFT JOIN raw.pos_receipts AS r USING (batch_id, receipt_no)
    WHERE s.batch_id = %(batch_id)s
)
SELECT
    count(*) FILTER (WHERE sale_id IS NULL OR customer_id IS NULL
        OR receipt_no IS NULL OR sold_at IS NULL OR store_id IS NULL OR payment_type_id IS NULL
        OR amount IS NULL) AS missing_required,
    count(*) FILTER (WHERE sale_id IS NOT NULL AND sale_count > 1) AS duplicate_sale,
    count(*) FILTER (WHERE customer_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM dwh.customers AS c WHERE c.customer_id = b.customer_id
    )) AS unknown_customer,
    count(*) FILTER (WHERE EXISTS (
        SELECT 1 FROM staging.sale_items i LEFT JOIN dwh.products p USING(product_id)
        WHERE i.batch_id=b.batch_id AND i.sale_id=b.sale_id
          AND (p.product_id IS NULL OR i.quantity<=0 OR i.unit_price<=0)
    )) AS unknown_product,
    count(*) FILTER (WHERE payment_type_id IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM dwh.payment_types AS t WHERE t.payment_type_id = b.payment_type_id
    )) AS unknown_payment_type,
    count(*) FILTER (WHERE amount <= 0 OR paid_total IS DISTINCT FROM amount
        OR (second_amount IS NULL) <> (second_method IS NULL)
        OR second_amount <= 0 OR second_amount >= amount
        OR second_method = payment_type_id
        OR (second_method IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM dwh.payment_types t WHERE t.payment_type_id=b.second_method
        ))) AS invalid_payment,
    count(*) FILTER (WHERE sales_channel IS NULL OR btrim(sales_channel) = '') AS channel_null,
    count(*) FILTER (WHERE sales_channel IS NOT NULL
        AND sales_channel NOT IN ('counter', 'kiosk', 'mobile_app', 'delivery_app')) AS channel_unknown,
    count(*) FILTER (WHERE document->>'synchronized_at' IS NOT NULL
        AND (document->>'synchronized_at')::timestamptz - (sold_at AT TIME ZONE 'Europe/Moscow')
            > interval '15 minutes') AS sync_delay
FROM batch AS b;
