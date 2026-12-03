-- Учебная партия магазина канцтоваров. Продажи и способы оплаты имеют разную детализацию.
WITH checks AS (
    SELECT s.sale_id, s.customer_id, s.amount, count(p.sale_id) AS methods,
           coalesce(sum(p.amount),0) AS tender_total
    FROM dwh.sales s LEFT JOIN dwh.sale_payments p USING (sale_id)
    WHERE s.receipt_no ~ '^K01-10[0-9]{3}$'
    GROUP BY s.sale_id
)
SELECT count(*) AS receipts, count(DISTINCT customer_id) AS buyers,
       count(*) FILTER (WHERE methods=2) AS split_receipts,
       round(avg(amount),2) AS average_receipt,
       percentile_disc(0.5) WITHIN GROUP (ORDER BY amount) AS median_receipt,
       count(*) FILTER (WHERE methods=0 OR tender_total<>amount) AS unbalanced_receipts
FROM checks;

WITH combinations AS (
    SELECT sale_id, string_agg(t.name,' + ' ORDER BY t.payment_type_id) AS methods
    FROM dwh.sale_payments p JOIN dwh.payment_types t USING(payment_type_id)
    WHERE sale_id IN (SELECT sale_id FROM dwh.sales WHERE receipt_no ~ '^K01-10[0-9]{3}$') GROUP BY sale_id
)
SELECT methods, count(*) AS receipts FROM combinations GROUP BY methods ORDER BY receipts DESC;

SELECT name, sum(p.amount) AS amount,
       round(100*sum(p.amount)/sum(sum(p.amount)) OVER (),2) AS pct_of_receipt_value
FROM dwh.sale_payments p JOIN dwh.payment_types t USING(payment_type_id)
WHERE sale_id IN (SELECT sale_id FROM dwh.sales WHERE receipt_no ~ '^K01-10[0-9]{3}$') GROUP BY name ORDER BY amount DESC;

SELECT count(*) FILTER (WHERE visits=1) AS one_time_buyers,
       count(*) FILTER (WHERE visits>1) AS returning_buyers
FROM (SELECT customer_id,count(*) AS visits FROM dwh.sales
      WHERE sale_id IN (SELECT sale_id FROM dwh.sales WHERE receipt_no ~ '^K01-10[0-9]{3}$') GROUP BY customer_id) visits;

WITH baskets AS (
    SELECT s.sale_id, s.amount, count(i.line_no) AS lines,
           sum(i.quantity*i.unit_price) AS basket_amount
    FROM dwh.sales s LEFT JOIN dwh.sale_items i USING(sale_id)
    WHERE s.receipt_no ~ '^K01-10[0-9]{3}$'
    GROUP BY s.sale_id
)
SELECT sum(lines) AS item_lines, max(lines) AS largest_basket,
       count(*) FILTER (WHERE lines>1) AS multi_item_receipts,
       count(*) FILTER (WHERE basket_amount IS DISTINCT FROM amount) AS mismatches
FROM baskets;

SELECT st.city, st.name AS store, count(*) AS receipts, sum(s.amount) AS receipt_value
FROM dwh.sales s JOIN dwh.stores st USING(store_id)
WHERE s.receipt_no ~ '^K01-10[0-9]{3}$'
GROUP BY st.city,st.name ORDER BY st.city,st.name;
