"""Track investigations and Telegram replies per failed attempt."""
from alembic import op

revision = "0015"
down_revision = "0014"


def upgrade():
    op.execute("""CREATE TABLE obs.investigations (
        investigation_id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        incident_id integer NOT NULL REFERENCES obs.incidents,
        try_number integer NOT NULL CHECK (try_number > 0),
        chat_id text NOT NULL,
        alert_message_id bigint NOT NULL,
        reply_message_id bigint,
        status text NOT NULL DEFAULT 'pending' CHECK (status IN
            ('pending','ready','sending','delivered','failed','delivery_uncertain')),
        attempts integer NOT NULL DEFAULT 0,
        next_attempt_at timestamptz NOT NULL DEFAULT now(),
        result jsonb,
        last_error text,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE (incident_id, try_number))""")


def downgrade():
    op.drop_table("investigations", schema="obs")
