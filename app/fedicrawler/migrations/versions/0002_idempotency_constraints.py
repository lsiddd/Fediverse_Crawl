"""idempotency constraints

Revision ID: 0002
Revises: 0001
Create Date: 2026-04-26

"""
from typing import Sequence, Union

from alembic import op

revision: str = "0002"
down_revision: Union[str, None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute(
        """
        DELETE FROM attachments a
        USING attachments b
        WHERE a.id > b.id
          AND a.post_id = b.post_id
          AND a.remote_url IS NOT DISTINCT FROM b.remote_url
        """
    )
    op.execute(
        """
        DELETE FROM mentions a
        USING mentions b
        WHERE a.id > b.id
          AND a.post_id = b.post_id
          AND a.href IS NOT DISTINCT FROM b.href
          AND a.name IS NOT DISTINCT FROM b.name
        """
    )
    op.create_unique_constraint(
        "uq_attachments_post_remote_url",
        "attachments",
        ["post_id", "remote_url"],
    )
    op.create_unique_constraint(
        "uq_mentions_post_href_name",
        "mentions",
        ["post_id", "href", "name"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_mentions_post_href_name", "mentions", type_="unique")
    op.drop_constraint("uq_attachments_post_remote_url", "attachments", type_="unique")
