"""Operational POS metadata; fiscal documents are unique per register."""
from alembic import op

revision = "src_0002"
down_revision = "src_0001"


def upgrade():
    op.execute("""
        ALTER TABLE source.pos_receipts
          ADD COLUMN register_no text,
          ADD COLUMN fiscal_document_no bigint,
          ADD COLUMN shift_no integer,
          ADD COLUMN cashier_code text,
          ADD COLUMN receipt_status text NOT NULL DEFAULT 'completed'
              CHECK(receipt_status IN ('completed','cancelled')),
          ADD COLUMN pos_version text,
          ADD COLUMN synchronized_at timestamptz;
        WITH numbered AS (
          SELECT receipt_no, row_number() OVER (ORDER BY local_time,receipt_no) AS n
          FROM source.pos_receipts
        )
        UPDATE source.pos_receipts p SET
          register_no=split_part(p.receipt_no,'-',1),
          fiscal_document_no=20000+n.n,
          shift_no=1+(local_time::date-date '2026-08-01')*2+(extract(hour from local_time)>=16)::int,
          cashier_code='EMP-'||(1+((local_time::date-date '2026-08-01')+
                    (extract(hour from local_time)>=16)::int)%5)::text,
          pos_version=CASE WHEN local_time < timestamp '2026-10-01' THEN '4.8' ELSE '4.9' END,
          synchronized_at=(local_time AT TIME ZONE 'Europe/Moscow')+(5+n.n%110)*interval '1 second'
        FROM numbered n WHERE n.receipt_no=p.receipt_no;
        ALTER TABLE source.pos_receipts
          ALTER COLUMN register_no SET NOT NULL, ALTER COLUMN fiscal_document_no SET NOT NULL,
          ALTER COLUMN shift_no SET NOT NULL, ALTER COLUMN cashier_code SET NOT NULL,
          ALTER COLUMN pos_version SET NOT NULL, ALTER COLUMN synchronized_at SET NOT NULL,
          ADD UNIQUE(register_no,fiscal_document_no);
    """)


def downgrade():
    raise NotImplementedError("Preserve source operational metadata")
