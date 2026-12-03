"""Place the identity primary key first in physical column order."""
from pathlib import Path
from runpy import run_path

revision = "0013"
down_revision = "0012"


def upgrade():
    rebuild = run_path(str(Path(__file__).resolve().parents[1] / "pk_first" / "rebuild.py"))["rebuild"]
    rebuild("sales_demo",
            {"staging.sales": "staging_sale_id",
             "staging.sale_items": "staging_item_id",
             "dwh.sale_items": "sale_item_id",
             "dwh.sale_payments": "sale_payment_id",
             "obs.dq_results": "result_id",
             "obs.incidents": "incident_id"},
            "dwh.sale_item_payment_allocations")


def downgrade():
    raise NotImplementedError("Restore a pre-migration backup to recover the old physical order")
