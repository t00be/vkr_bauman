ALTER TABLE ONLY dwh.customers
    ADD CONSTRAINT customers_pkey PRIMARY KEY (customer_id);

ALTER TABLE ONLY dwh.customers
    ADD CONSTRAINT customers_source_code_key UNIQUE (source_code);

ALTER TABLE ONLY dwh.customers
    ADD CONSTRAINT customers_source_id_key UNIQUE (source_id);

ALTER TABLE ONLY dwh.products
    ADD CONSTRAINT products_pkey PRIMARY KEY (product_id);

ALTER TABLE ONLY dwh.products
    ADD CONSTRAINT products_source_code_key UNIQUE (source_code);

ALTER TABLE ONLY dwh.payment_types
    ADD CONSTRAINT payment_types_pkey PRIMARY KEY (payment_type_id);

ALTER TABLE ONLY dwh.payment_types
    ADD CONSTRAINT payment_types_source_code_key UNIQUE (source_code);

ALTER TABLE ONLY dwh.stores
    ADD CONSTRAINT stores_pkey PRIMARY KEY (store_id);

ALTER TABLE ONLY dwh.stores
    ADD CONSTRAINT stores_source_code_key UNIQUE (source_code);

ALTER TABLE ONLY dwh.stores
    ADD CONSTRAINT stores_source_id_key UNIQUE (source_id);

ALTER TABLE ONLY dwh.sales
    ADD CONSTRAINT sales_pkey PRIMARY KEY (sale_id);

ALTER TABLE ONLY dwh.sales
    ADD CONSTRAINT sales_receipt_no_key UNIQUE (receipt_no);

ALTER TABLE ONLY dwh.sale_items
    ADD CONSTRAINT sale_items_pkey PRIMARY KEY (sale_item_id);

ALTER TABLE ONLY dwh.sale_items
    ADD CONSTRAINT sale_items_sale_id_line_no_key UNIQUE (sale_id, line_no);

ALTER TABLE ONLY dwh.sale_payments
    ADD CONSTRAINT sale_payments_pkey PRIMARY KEY (sale_payment_id);

ALTER TABLE ONLY dwh.sale_payments
    ADD CONSTRAINT sale_payments_sale_id_payment_type_id_key UNIQUE (sale_id, payment_type_id);

ALTER TABLE ONLY staging.sales
    ADD CONSTRAINT sales_pkey PRIMARY KEY (staging_sale_id);

ALTER TABLE ONLY staging.sale_items
    ADD CONSTRAINT sale_items_pkey PRIMARY KEY (staging_item_id);

ALTER TABLE dwh.sale_items
    ADD CONSTRAINT item_timestamp CHECK ((sold_at IS NOT NULL)) NOT VALID;

ALTER TABLE dwh.sale_payments
    ADD CONSTRAINT payment_timestamp CHECK ((sold_at IS NOT NULL)) NOT VALID;

CREATE INDEX sales_sold_at ON dwh.sales USING btree (sold_at);

CREATE INDEX sales_store_time ON dwh.sales USING btree (store_id, sold_at);

CREATE INDEX sales_customer ON dwh.sales USING btree (customer_id);

CREATE INDEX sales_channel_time ON dwh.sales USING btree (sales_channel, sold_at);

CREATE INDEX sales_shift ON dwh.sales USING btree (shift_no);

CREATE INDEX sale_items_product ON dwh.sale_items USING btree (product_id);

CREATE INDEX sale_items_sold_at ON dwh.sale_items USING btree (sold_at);

CREATE INDEX sale_payments_type ON dwh.sale_payments USING btree (payment_type_id);

CREATE INDEX sale_payments_sold_at ON dwh.sale_payments USING btree (sold_at);

CREATE INDEX staging_sales_batch ON staging.sales USING btree (batch_id, sale_id);

CREATE INDEX staging_sales_batch_only ON staging.sales USING btree (batch_id);

CREATE INDEX staging_sales_receipt ON staging.sales USING btree (receipt_no);

CREATE INDEX staging_items_batch ON staging.sale_items USING btree (batch_id, sale_id);

CREATE INDEX staging_items_batch_only ON staging.sale_items USING btree (batch_id);

CREATE TRIGGER audit_dates BEFORE UPDATE ON dwh.customers FOR EACH ROW EXECUTE FUNCTION dwh.keep_audit_dates();

CREATE TRIGGER audit_dates BEFORE UPDATE ON dwh.products FOR EACH ROW EXECUTE FUNCTION dwh.keep_audit_dates();

CREATE TRIGGER audit_dates BEFORE UPDATE ON dwh.payment_types FOR EACH ROW EXECUTE FUNCTION dwh.keep_audit_dates();

CREATE TRIGGER audit_dates BEFORE UPDATE ON dwh.stores FOR EACH ROW EXECUTE FUNCTION dwh.keep_audit_dates();

ALTER TABLE ONLY dwh.sales
    ADD CONSTRAINT sales_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES dwh.customers(customer_id);

ALTER TABLE ONLY dwh.sales
    ADD CONSTRAINT sales_store_id_fkey FOREIGN KEY (store_id) REFERENCES dwh.stores(store_id);

ALTER TABLE ONLY dwh.sale_items
    ADD CONSTRAINT sale_items_product_id_fkey FOREIGN KEY (product_id) REFERENCES dwh.products(product_id);

ALTER TABLE ONLY dwh.sale_items
    ADD CONSTRAINT sale_items_sale_id_fkey FOREIGN KEY (sale_id) REFERENCES dwh.sales(sale_id);

ALTER TABLE ONLY dwh.sale_payments
    ADD CONSTRAINT sale_payments_payment_type_id_fkey FOREIGN KEY (payment_type_id) REFERENCES dwh.payment_types(payment_type_id);

ALTER TABLE ONLY dwh.sale_payments
    ADD CONSTRAINT sale_payments_sale_id_fkey FOREIGN KEY (sale_id) REFERENCES dwh.sales(sale_id);
