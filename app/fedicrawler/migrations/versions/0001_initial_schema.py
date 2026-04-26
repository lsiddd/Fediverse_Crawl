"""initial schema

Revision ID: 0001
Revises:
Create Date: 2026-04-25

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table(
        "raw_objects",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("activitypub_id", sa.Text(), nullable=True),
        sa.Column("host", sa.Text(), nullable=False),
        sa.Column("object_type", sa.Text(), nullable=True),
        sa.Column("fetched_at", TS, nullable=False),
        sa.Column("http_status", sa.Integer(), nullable=True),
        sa.Column("content_type", sa.Text(), nullable=True),
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("sha256", sa.Text(), nullable=True),
        sa.Column("raw_json", JSONB(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("canonical_url"),
    )
    op.create_index("ix_raw_objects_host_fetched", "raw_objects", ["host", "fetched_at"])
    op.create_index("ix_raw_objects_activitypub_id", "raw_objects", ["activitypub_id"])
    op.create_index("ix_raw_objects_host", "raw_objects", ["host"])
    op.create_index("ix_raw_objects_object_type", "raw_objects", ["object_type"])

    op.create_table(
        "instances",
        sa.Column("host", sa.Text(), nullable=False),
        sa.Column("software_name", sa.Text(), nullable=True),
        sa.Column("software_version", sa.Text(), nullable=True),
        sa.Column("open_registrations", sa.Boolean(), nullable=True),
        sa.Column("total_users", sa.Integer(), nullable=True),
        sa.Column("local_posts", sa.Integer(), nullable=True),
        sa.Column("first_seen", TS, nullable=False),
        sa.Column("last_seen", TS, nullable=True),
        sa.Column("raw_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("host"),
    )

    op.create_table(
        "actors",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("host", sa.Text(), nullable=False),
        sa.Column("preferred_username", sa.Text(), nullable=True),
        sa.Column("display_name", sa.Text(), nullable=True),
        sa.Column("summary_html", sa.Text(), nullable=True),
        sa.Column("actor_type", sa.Text(), nullable=True),
        sa.Column("url", sa.Text(), nullable=True),
        sa.Column("inbox", sa.Text(), nullable=True),
        sa.Column("shared_inbox", sa.Text(), nullable=True),
        sa.Column("outbox", sa.Text(), nullable=True),
        sa.Column("followers_url", sa.Text(), nullable=True),
        sa.Column("following_url", sa.Text(), nullable=True),
        sa.Column("icon_url", sa.Text(), nullable=True),
        sa.Column("image_url", sa.Text(), nullable=True),
        sa.Column("bot", sa.Boolean(), nullable=True),
        sa.Column("discoverable", sa.Boolean(), nullable=True),
        sa.Column("indexable", sa.Boolean(), nullable=True),
        sa.Column("first_seen", TS, nullable=False),
        sa.Column("last_seen", TS, nullable=True),
        sa.Column("raw_object_id", sa.BigInteger(), sa.ForeignKey("raw_objects.id"), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_actors_host", "actors", ["host"])
    op.create_index("ix_actors_host_username", "actors", ["host", "preferred_username"])

    op.create_table(
        "posts",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("actor_id", sa.Text(), sa.ForeignKey("actors.id"), nullable=True),
        sa.Column("host", sa.Text(), nullable=False),
        sa.Column("post_type", sa.Text(), nullable=True),
        sa.Column("visibility", sa.Text(), nullable=False),
        sa.Column("content_html", sa.Text(), nullable=True),
        sa.Column("content_text", sa.Text(), nullable=True),
        sa.Column("summary", sa.Text(), nullable=True),
        sa.Column("sensitive", sa.Boolean(), nullable=True),
        sa.Column("language", sa.Text(), nullable=True),
        sa.Column("published_at", TS, nullable=True),
        sa.Column("updated_at", TS, nullable=True),
        sa.Column("discovered_at", TS, nullable=False),
        sa.Column("in_reply_to", sa.Text(), nullable=True),
        sa.Column("url", sa.Text(), nullable=True),
        sa.Column("conversation", sa.Text(), nullable=True),
        sa.Column("raw_object_id", sa.BigInteger(), sa.ForeignKey("raw_objects.id"), nullable=True),
        sa.CheckConstraint("visibility IN ('public', 'unlisted')", name="ck_posts_visibility"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_posts_actor_id", "posts", ["actor_id"])
    op.create_index("ix_posts_host", "posts", ["host"])
    op.create_index("ix_posts_host_published", "posts", ["host", "published_at"])
    op.create_index("ix_posts_published_at", "posts", ["published_at"])

    op.create_table(
        "post_edges",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source_post_id", sa.Text(), nullable=False),
        sa.Column("target_post_id", sa.Text(), nullable=False),
        sa.Column("relation", sa.Text(), nullable=False),
        sa.Column("discovered_at", TS, nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("source_post_id", "target_post_id", "relation", name="uq_post_edges"),
    )
    op.create_index("ix_post_edges_source", "post_edges", ["source_post_id"])
    op.create_index("ix_post_edges_target", "post_edges", ["target_post_id"])

    op.create_table(
        "attachments",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("post_id", sa.Text(), sa.ForeignKey("posts.id"), nullable=False),
        sa.Column("remote_url", sa.Text(), nullable=True),
        sa.Column("local_url", sa.Text(), nullable=True),
        sa.Column("media_type", sa.Text(), nullable=True),
        sa.Column("kind", sa.Text(), nullable=True),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column("blurhash", sa.Text(), nullable=True),
        sa.Column("width", sa.Integer(), nullable=True),
        sa.Column("height", sa.Integer(), nullable=True),
        sa.Column("duration", sa.Float(), nullable=True),
        sa.Column("sha256", sa.Text(), nullable=True),
        sa.Column("size_bytes", sa.BigInteger(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_attachments_post_id", "attachments", ["post_id"])

    op.create_table(
        "tags",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name", "kind", name="uq_tags_name_kind"),
    )

    op.create_table(
        "post_tags",
        sa.Column("post_id", sa.Text(), sa.ForeignKey("posts.id"), nullable=False),
        sa.Column("tag_id", sa.BigInteger(), sa.ForeignKey("tags.id"), nullable=False),
        sa.PrimaryKeyConstraint("post_id", "tag_id"),
    )

    op.create_table(
        "mentions",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("post_id", sa.Text(), sa.ForeignKey("posts.id"), nullable=False),
        sa.Column("actor_id", sa.Text(), nullable=True),
        sa.Column("href", sa.Text(), nullable=True),
        sa.Column("name", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_mentions_post_id", "mentions", ["post_id"])
    op.create_index("ix_mentions_actor_id", "mentions", ["actor_id"])

    op.create_table(
        "crawl_frontier",
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column("kind", sa.Text(), nullable=False),
        sa.Column("host", sa.Text(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("depth", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_fetch_at", TS, nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_status", sa.Integer(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("url"),
    )
    op.create_index("ix_frontier_next_fetch", "crawl_frontier", ["next_fetch_at", "priority"])
    op.create_index("ix_frontier_host", "crawl_frontier", ["host"])

    op.create_table(
        "tombstones",
        sa.Column("object_id", sa.Text(), nullable=False),
        sa.Column("deleted_at", TS, nullable=True),
        sa.Column("seen_at", TS, nullable=False),
        sa.Column("raw_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("object_id"),
    )


def downgrade() -> None:
    op.drop_table("tombstones")
    op.drop_table("crawl_frontier")
    op.drop_table("mentions")
    op.drop_table("post_tags")
    op.drop_table("tags")
    op.drop_table("attachments")
    op.drop_table("post_edges")
    op.drop_table("posts")
    op.drop_table("actors")
    op.drop_table("instances")
    op.drop_table("raw_objects")
