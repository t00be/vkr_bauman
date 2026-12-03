from alembic import op

revision = "0005"
down_revision = '0004'


def upgrade():
    op.get_bind().connection.cursor().execute(r"""CREATE FUNCTION source.keep_audit_dates() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 NEW.created_at := OLD.created_at;
 IF (to_jsonb(NEW) - 'updated_at' - 'created_at') IS DISTINCT FROM
    (to_jsonb(OLD) - 'updated_at' - 'created_at') THEN NEW.updated_at := clock_timestamp();
 ELSE NEW.updated_at := OLD.updated_at;
 END IF;
 RETURN NEW;
END $$;
DO $$
DECLARE rel regclass;
BEGIN
 FOREACH rel IN ARRAY ARRAY['source.customers'::regclass,'source.products'::regclass,
 'source.payment_types'::regclass,'dwh.customers'::regclass,'dwh.products'::regclass,'dwh.payment_types'::regclass]
 LOOP
 EXECUTE format('ALTER TABLE %s ADD COLUMN created_at timestamptz NOT NULL DEFAULT now(), ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now()',rel);
 EXECUTE format('CREATE TRIGGER audit_dates BEFORE UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION source.keep_audit_dates()',rel);
 END LOOP;
END $$;
ALTER TABLE staging.sale_items ADD COLUMN sold_at timestamp;
ALTER TABLE dwh.sale_items ADD COLUMN sold_at timestamp;
ALTER TABLE dwh.sale_payments ADD COLUMN sold_at timestamp;
UPDATE dwh.sale_items i SET sold_at=s.sold_at FROM dwh.sales s WHERE s.sale_id=i.sale_id;
UPDATE dwh.sale_payments p SET sold_at=s.sold_at FROM dwh.sales s WHERE s.sale_id=p.sale_id;
ALTER TABLE obs.dq_results ADD COLUMN checked_at timestamptz DEFAULT now(), ADD COLUMN first_sale_at timestamp, ADD COLUMN last_sale_at timestamp;
ALTER TABLE obs.incidents ADD COLUMN recorded_at timestamptz DEFAULT now();""")


def downgrade():
    raise NotImplementedError("Data migrations are forward-only")
