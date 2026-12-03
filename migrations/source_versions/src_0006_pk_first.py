"""Place the identity primary key first in physical column order."""
from pathlib import Path
from runpy import run_path

revision = "src_0006"
down_revision = "src_0005"


def upgrade():
    rebuild = run_path(str(Path(__file__).resolve().parents[1] / "pk_first" / "rebuild.py"))["rebuild"]
    rebuild("retail_source",
            {"source.pos_receipts": "receipt_id", "source.stores": "store_id", "source.cashiers": "cashier_id"},
            "source.receipt_item_payment_shares")


def downgrade():
    raise NotImplementedError("Restore a pre-migration backup to recover the old physical order")
