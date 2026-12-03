ALTER TABLE ONLY source.stores
    ADD CONSTRAINT stores_pkey PRIMARY KEY (store_id);

ALTER TABLE ONLY source.stores
    ADD CONSTRAINT stores_store_code_key UNIQUE (store_code);

ALTER TABLE ONLY source.cashiers
    ADD CONSTRAINT cashiers_pkey PRIMARY KEY (cashier_id);

ALTER TABLE ONLY source.cashiers
    ADD CONSTRAINT cashiers_cashier_code_key UNIQUE (cashier_code);

ALTER TABLE ONLY source.cashiers
    ADD CONSTRAINT cashiers_store_id_cashier_id_key UNIQUE (store_id, cashier_id);

ALTER TABLE ONLY source.customers
    ADD CONSTRAINT customers_pkey PRIMARY KEY (customer_id);

ALTER TABLE ONLY source.customers
    ADD CONSTRAINT customers_loyalty_code_key UNIQUE (loyalty_code);

ALTER TABLE ONLY source.products
    ADD CONSTRAINT products_pkey PRIMARY KEY (product_id);

ALTER TABLE ONLY source.products
    ADD CONSTRAINT products_sku_key UNIQUE (sku);

ALTER TABLE ONLY source.payment_types
    ADD CONSTRAINT payment_types_pkey PRIMARY KEY (payment_type_id);

ALTER TABLE ONLY source.payment_types
    ADD CONSTRAINT payment_types_tender_code_key UNIQUE (tender_code);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_pkey PRIMARY KEY (receipt_id);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_receipt_no_key UNIQUE (receipt_no);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_register_no_fiscal_document_no_key UNIQUE (register_no, fiscal_document_no);

CREATE INDEX pos_receipts_store_time ON source.pos_receipts USING btree (store_id, local_time);

CREATE INDEX pos_receipts_customer ON source.pos_receipts USING btree (customer_id);

CREATE INDEX pos_receipts_status_time ON source.pos_receipts USING btree (receipt_status, local_time);

CREATE INDEX pos_receipts_fiscal ON source.pos_receipts USING btree (fiscal_document_no);

CREATE INDEX pos_receipts_channel_time ON source.pos_receipts USING btree (sales_channel, local_time);

CREATE INDEX cashiers_store ON source.cashiers USING btree (store_id);

CREATE TRIGGER audit_dates BEFORE UPDATE ON source.cashiers FOR EACH ROW EXECUTE FUNCTION source.audit_directory();

CREATE TRIGGER audit_dates BEFORE UPDATE ON source.stores FOR EACH ROW EXECUTE FUNCTION source.audit_directory();

CREATE TRIGGER audit_dates BEFORE UPDATE ON source.customers FOR EACH ROW EXECUTE FUNCTION source.audit_directory();

CREATE TRIGGER audit_dates BEFORE UPDATE ON source.products FOR EACH ROW EXECUTE FUNCTION source.audit_directory();

CREATE TRIGGER audit_dates BEFORE UPDATE ON source.payment_types FOR EACH ROW EXECUTE FUNCTION source.audit_directory();

ALTER TABLE ONLY source.cashiers
    ADD CONSTRAINT cashiers_store_id_fkey FOREIGN KEY (store_id) REFERENCES source.stores(store_id);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_customer_id_fkey FOREIGN KEY (customer_id) REFERENCES source.customers(customer_id);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_store_id_fkey FOREIGN KEY (store_id) REFERENCES source.stores(store_id);

ALTER TABLE ONLY source.pos_receipts
    ADD CONSTRAINT pos_receipts_store_id_cashier_id_fkey FOREIGN KEY (store_id, cashier_id) REFERENCES source.cashiers(store_id, cashier_id);
