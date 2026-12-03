"""Allow the foreign_key rule type."""
from alembic import op

revision = "0017"
down_revision = "0016"


def upgrade():
    op.execute("""ALTER TABLE obs.dq_rules DROP CONSTRAINT dq_rules_rule_type_check;
        ALTER TABLE obs.dq_rules ADD CONSTRAINT dq_rules_rule_type_check CHECK (rule_type IN
            ('not_null','unique','accepted_values','non_negative','foreign_key','schema_has_columns'))""")


def downgrade():
    raise NotImplementedError("Forward-only migration")
