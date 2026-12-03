"""Stores, registers and cashier assignments in the POS system."""
from alembic import op

revision = "src_0003"
down_revision = "src_0002"


def upgrade():
    op.execute("""
        CREATE TABLE source.stores (
          store_code text PRIMARY KEY,display_name text NOT NULL,city text NOT NULL,
          pos_cluster text NOT NULL,created_at timestamptz NOT NULL DEFAULT now(),
          updated_at timestamptz NOT NULL DEFAULT now()
        );
        INSERT INTO source.stores(store_code,display_name,city,pos_cluster) VALUES
          ('M01','Центральный','Москва','POS-M'),('M02','Северный','Москва','POS-M'),
          ('T01','Вокзальный','Тула','POS-T'),('T02','Заречье','Тула','POS-T'),
          ('R01','Первомайский','Рязань','POS-R'),('R02','Южный','Рязань','POS-R');
        CREATE TABLE source.cashiers (
          cashier_code text PRIMARY KEY,store_code text NOT NULL REFERENCES source.stores,
          display_name text NOT NULL,created_at timestamptz NOT NULL DEFAULT now(),
          updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(store_code,cashier_code)
        );
        INSERT INTO source.cashiers(cashier_code,store_code,display_name)
        SELECT store_code||'-C'||i,store_code,'Кассир '||store_code||'-'||i
        FROM source.stores CROSS JOIN generate_series(1,4) i;
        CREATE FUNCTION source.audit_directory() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          NEW.created_at=OLD.created_at;
          NEW.updated_at=CASE WHEN (to_jsonb(NEW)-'updated_at') IS DISTINCT FROM
                                   (to_jsonb(OLD)-'updated_at') THEN clock_timestamp() ELSE OLD.updated_at END;
          RETURN NEW;
        END $$;
        CREATE TRIGGER audit_dates BEFORE UPDATE ON source.stores FOR EACH ROW EXECUTE FUNCTION source.audit_directory();
        CREATE TRIGGER audit_dates BEFORE UPDATE ON source.cashiers FOR EACH ROW EXECUTE FUNCTION source.audit_directory();
        ALTER TABLE source.pos_receipts ADD COLUMN store_code text REFERENCES source.stores;
        WITH home AS (
          SELECT receipt_no,(ARRAY['M01','M02','T01','T02','R01','R02'])
              [1+mod(get_byte(decode(md5(loyalty_code),'hex'),0),6)] AS home_store
          FROM source.pos_receipts)
        UPDATE source.pos_receipts p SET store_code=h.home_store FROM home h WHERE h.receipt_no=p.receipt_no;
        UPDATE source.pos_receipts SET store_code=left(store_code,2)||
          CASE right(store_code,1) WHEN '1' THEN '2' ELSE '1' END
          WHERE get_byte(decode(md5(receipt_no),'hex'),0)<32;
        UPDATE source.pos_receipts SET register_no=store_code||'-R'||(1+mod(fiscal_document_no,2)),
          cashier_code=store_code||'-C'||(1+mod(shift_no+mod(fiscal_document_no,2),4));
        ALTER TABLE source.pos_receipts ALTER COLUMN store_code SET NOT NULL,
          ADD FOREIGN KEY(store_code,cashier_code) REFERENCES source.cashiers(store_code,cashier_code);
    """)


def downgrade():
    raise NotImplementedError("Preserve source store assignments")
