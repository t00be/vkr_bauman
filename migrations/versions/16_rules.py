"""Store DQ rule proposals and manual approvals."""
from alembic import op

revision = "0016"
down_revision = "0015"


def upgrade():
    op.execute("""CREATE TABLE obs.dq_rules (
        rule_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        asset text NOT NULL,
        column_name text,
        rule_type text NOT NULL CHECK (rule_type IN
            ('not_null','unique','accepted_values','non_negative','schema_has_columns')),
        params jsonb NOT NULL DEFAULT '{}'::jsonb,
        threshold integer NOT NULL DEFAULT 0 CHECK (threshold >= 0),
        status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','approved','rejected')),
        proposed_by integer REFERENCES obs.investigations,
        proposed_at timestamptz NOT NULL DEFAULT now(),
        approved_at timestamptz,
        UNIQUE (asset, column_name, rule_type, params))""")


def downgrade():
    raise NotImplementedError("Proposals and approvals are forward-only history")
