from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship

from fedicrawler.db.engine import Base

_TS = DateTime(timezone=True)


class RawObject(Base):
    __tablename__ = "raw_objects"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    activitypub_id: Mapped[str | None] = mapped_column(Text, index=True)
    host: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    object_type: Mapped[str | None] = mapped_column(Text, index=True)
    fetched_at: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    http_status: Mapped[int | None] = mapped_column(Integer)
    content_type: Mapped[str | None] = mapped_column(Text)
    etag: Mapped[str | None] = mapped_column(Text)
    last_modified: Mapped[str | None] = mapped_column(Text)
    sha256: Mapped[str | None] = mapped_column(Text)
    raw_json: Mapped[dict] = mapped_column(JSONB, nullable=False)

    __table_args__ = (Index("ix_raw_objects_host_fetched", "host", "fetched_at"),)


class Instance(Base):
    __tablename__ = "instances"

    host: Mapped[str] = mapped_column(Text, primary_key=True)
    software_name: Mapped[str | None] = mapped_column(Text)
    software_version: Mapped[str | None] = mapped_column(Text)
    open_registrations: Mapped[bool | None] = mapped_column(Boolean)
    total_users: Mapped[int | None] = mapped_column(Integer)
    local_posts: Mapped[int | None] = mapped_column(Integer)
    first_seen: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    last_seen: Mapped[datetime | None] = mapped_column(_TS)
    raw_json: Mapped[dict | None] = mapped_column(JSONB)


class Actor(Base):
    __tablename__ = "actors"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    host: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    preferred_username: Mapped[str | None] = mapped_column(Text)
    display_name: Mapped[str | None] = mapped_column(Text)
    summary_html: Mapped[str | None] = mapped_column(Text)
    actor_type: Mapped[str | None] = mapped_column(Text)
    url: Mapped[str | None] = mapped_column(Text)
    inbox: Mapped[str | None] = mapped_column(Text)
    shared_inbox: Mapped[str | None] = mapped_column(Text)
    outbox: Mapped[str | None] = mapped_column(Text)
    followers_url: Mapped[str | None] = mapped_column(Text)
    following_url: Mapped[str | None] = mapped_column(Text)
    icon_url: Mapped[str | None] = mapped_column(Text)
    image_url: Mapped[str | None] = mapped_column(Text)
    bot: Mapped[bool | None] = mapped_column(Boolean)
    discoverable: Mapped[bool | None] = mapped_column(Boolean)
    indexable: Mapped[bool | None] = mapped_column(Boolean)
    first_seen: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    last_seen: Mapped[datetime | None] = mapped_column(_TS)
    raw_object_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("raw_objects.id"))

    posts: Mapped[list["Post"]] = relationship("Post", back_populates="actor")

    __table_args__ = (Index("ix_actors_host_username", "host", "preferred_username"),)


class Post(Base):
    __tablename__ = "posts"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    actor_id: Mapped[str | None] = mapped_column(Text, ForeignKey("actors.id"), index=True)
    host: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    post_type: Mapped[str | None] = mapped_column(Text)
    visibility: Mapped[str] = mapped_column(Text, nullable=False)
    content_html: Mapped[str | None] = mapped_column(Text)
    content_text: Mapped[str | None] = mapped_column(Text)
    summary: Mapped[str | None] = mapped_column(Text)
    sensitive: Mapped[bool | None] = mapped_column(Boolean)
    language: Mapped[str | None] = mapped_column(Text)
    published_at: Mapped[datetime | None] = mapped_column(_TS, index=True)
    updated_at: Mapped[datetime | None] = mapped_column(_TS)
    discovered_at: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    in_reply_to: Mapped[str | None] = mapped_column(Text)
    url: Mapped[str | None] = mapped_column(Text)
    conversation: Mapped[str | None] = mapped_column(Text)
    raw_object_id: Mapped[int | None] = mapped_column(BigInteger, ForeignKey("raw_objects.id"))

    actor: Mapped["Actor | None"] = relationship("Actor", back_populates="posts")
    attachments: Mapped[list["Attachment"]] = relationship("Attachment", back_populates="post")
    post_tags: Mapped[list["PostTag"]] = relationship("PostTag", back_populates="post")
    mentions: Mapped[list["Mention"]] = relationship("Mention", back_populates="post")
    out_edges: Mapped[list["PostEdge"]] = relationship(
        "PostEdge",
        primaryjoin="Post.id == foreign(PostEdge.source_post_id)",
        viewonly=True,
    )

    __table_args__ = (
        CheckConstraint("visibility IN ('public', 'unlisted')", name="ck_posts_visibility"),
        Index("ix_posts_host_published", "host", "published_at"),
    )


class PostEdge(Base):
    __tablename__ = "post_edges"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source_post_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    target_post_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    relation: Mapped[str] = mapped_column(Text, nullable=False)
    discovered_at: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("source_post_id", "target_post_id", "relation", name="uq_post_edges"),
    )


class Attachment(Base):
    __tablename__ = "attachments"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    post_id: Mapped[str] = mapped_column(Text, ForeignKey("posts.id"), nullable=False, index=True)
    remote_url: Mapped[str | None] = mapped_column(Text)
    local_url: Mapped[str | None] = mapped_column(Text)
    media_type: Mapped[str | None] = mapped_column(Text)
    kind: Mapped[str | None] = mapped_column(Text)
    description: Mapped[str | None] = mapped_column(Text)
    blurhash: Mapped[str | None] = mapped_column(Text)
    width: Mapped[int | None] = mapped_column(Integer)
    height: Mapped[int | None] = mapped_column(Integer)
    duration: Mapped[float | None] = mapped_column(Float)
    sha256: Mapped[str | None] = mapped_column(Text)
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)

    post: Mapped["Post"] = relationship("Post", back_populates="attachments")

    __table_args__ = (UniqueConstraint("post_id", "remote_url", name="uq_attachments_post_remote_url"),)


class Tag(Base):
    __tablename__ = "tags"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    kind: Mapped[str] = mapped_column(Text, nullable=False)

    post_tags: Mapped[list["PostTag"]] = relationship("PostTag", back_populates="tag")

    __table_args__ = (UniqueConstraint("name", "kind", name="uq_tags_name_kind"),)


class PostTag(Base):
    __tablename__ = "post_tags"

    post_id: Mapped[str] = mapped_column(Text, ForeignKey("posts.id"), primary_key=True)
    tag_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("tags.id"), primary_key=True)

    post: Mapped["Post"] = relationship("Post", back_populates="post_tags")
    tag: Mapped["Tag"] = relationship("Tag", back_populates="post_tags")


class Mention(Base):
    __tablename__ = "mentions"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    post_id: Mapped[str] = mapped_column(Text, ForeignKey("posts.id"), nullable=False, index=True)
    actor_id: Mapped[str | None] = mapped_column(Text, index=True)
    href: Mapped[str | None] = mapped_column(Text)
    name: Mapped[str | None] = mapped_column(Text)

    post: Mapped["Post"] = relationship("Post", back_populates="mentions")

    __table_args__ = (UniqueConstraint("post_id", "href", "name", name="uq_mentions_post_href_name"),)


class CrawlFrontier(Base):
    __tablename__ = "crawl_frontier"

    url: Mapped[str] = mapped_column(Text, primary_key=True)
    kind: Mapped[str] = mapped_column(Text, nullable=False)
    host: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    depth: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_fetch_at: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_status: Mapped[int | None] = mapped_column(Integer)
    last_error: Mapped[str | None] = mapped_column(Text)

    __table_args__ = (Index("ix_frontier_next_fetch", "next_fetch_at", "priority"),)


class Tombstone(Base):
    __tablename__ = "tombstones"

    object_id: Mapped[str] = mapped_column(Text, primary_key=True)
    deleted_at: Mapped[datetime | None] = mapped_column(_TS)
    seen_at: Mapped[datetime] = mapped_column(_TS, nullable=False, default=datetime.utcnow)
    raw_json: Mapped[dict | None] = mapped_column(JSONB)
