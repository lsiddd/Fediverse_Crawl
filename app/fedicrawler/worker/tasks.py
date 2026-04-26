import hashlib
import logging
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

import bleach
import httpx
from bs4 import BeautifulSoup
from dateutil.parser import parse as parse_dt
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from fedicrawler.config import settings
from fedicrawler.crawler import extractor, fetcher, parser, visibility
from fedicrawler.db.engine import SessionLocal
from fedicrawler.db.models import (
    Actor,
    Attachment,
    CrawlFrontier,
    Instance,
    Mention,
    Post,
    PostEdge,
    PostTag,
    RawObject,
    Tag,
    Tombstone,
)
from fedicrawler.worker.celery_app import app

logger = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return parse_dt(str(value))
    except Exception:
        return None


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _as_list(v: Any) -> list[Any]:
    if v is None:
        return []
    return v if isinstance(v, list) else [v]


def _first_url(value: Any) -> str | None:
    for item in _as_list(value):
        if isinstance(item, str):
            return item
        if isinstance(item, dict):
            url = item.get("id") or item.get("href") or item.get("url")
            if isinstance(url, str):
                return url
    return None


def _urls(value: Any) -> list[str]:
    urls: list[str] = []
    for item in _as_list(value):
        if isinstance(item, str):
            urls.append(item)
        elif isinstance(item, dict):
            url = item.get("id") or item.get("href") or item.get("url")
            if isinstance(url, str):
                urls.append(url)
    return urls


def _text_from_html(html: str | None) -> str | None:
    if not html:
        return None
    return bleach.clean(html, tags=[], strip=True).strip() or None


def _language(data: dict[str, Any]) -> str | None:
    lang = data.get("language")
    if isinstance(lang, str):
        return lang
    content_map = data.get("contentMap")
    if isinstance(content_map, dict) and content_map:
        first_key = next(iter(content_map.keys()))
        return first_key if isinstance(first_key, str) else None
    return None


def _visibility_allowed(vis: str) -> bool:
    return vis == "public" or (vis == "unlisted" and settings.crawler_allow_unlisted)


def _enqueue(
    db,
    url: str,
    kind: str,
    priority: int = 0,
    depth: int = 0,
    next_fetch_at: datetime | None = None,
) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return
    if fetcher.already_seen(url):
        return
    host = parsed.netloc.lower()
    stmt = pg_insert(CrawlFrontier).values(
        url=url,
        kind=kind,
        host=host,
        priority=priority,
        depth=depth,
        next_fetch_at=next_fetch_at or _now(),
        attempts=0,
    ).on_conflict_do_update(
        index_elements=["url"],
        set_={
            "kind": kind,
            "priority": priority,
            "depth": depth,
            "next_fetch_at": next_fetch_at or _now(),
            "last_error": None,
        },
        where=CrawlFrontier.next_fetch_at > (next_fetch_at or _now()),
    )
    db.execute(stmt)


def _schedule_fetch(
    url: str,
    kind: str,
    depth: int,
    priority: int = 0,
    delay_seconds: int = 0,
    queue: str | None = None,
) -> None:
    if depth > settings.crawler_max_depth:
        return
    with SessionLocal() as db:
        _enqueue(
            db,
            url=url,
            kind=kind,
            priority=priority,
            depth=depth,
            next_fetch_at=_now() + timedelta(seconds=delay_seconds),
        )
        db.commit()


def schedule_url(url: str, kind: str, depth: int = 0, priority: int = 0, delay_seconds: int = 0) -> None:
    _schedule_fetch(url, kind, depth, priority=priority, delay_seconds=delay_seconds)


def _frontier_backoff(attempts: int) -> int:
    return min(3600, max(5, 2 ** min(attempts, 10)))


def _frontier_set_success(url: str, status: int | None = 200) -> None:
    with SessionLocal() as db:
        db.query(CrawlFrontier).filter(CrawlFrontier.url == url).delete(synchronize_session=False)
        db.commit()


def _frontier_set_retry(url: str, status: int | None, error: str, delay_seconds: int | None = None) -> None:
    with SessionLocal() as db:
        row = db.get(CrawlFrontier, url)
        if row is None:
            return
        delay = delay_seconds if delay_seconds is not None else _frontier_backoff(row.attempts)
        row.next_fetch_at = _now() + timedelta(seconds=delay)
        row.last_status = status
        row.last_error = error[:1000]
        db.commit()


@app.task(name="fedicrawler.worker.tasks.process_frontier")
def process_frontier(limit: int = 100) -> int:
    with SessionLocal() as db:
        rows = db.execute(
            text(
                """
                SELECT url, kind, depth
                FROM crawl_frontier
                WHERE next_fetch_at <= now()
                  AND depth <= :max_depth
                ORDER BY priority DESC, next_fetch_at ASC
                LIMIT :limit
                FOR UPDATE SKIP LOCKED
                """
            ),
            {"limit": limit, "max_depth": settings.crawler_max_depth},
        ).mappings().all()

        urls = [row["url"] for row in rows]
        if urls:
            for url in urls:
                frontier = db.get(CrawlFrontier, url)
                if frontier is not None:
                    frontier.attempts += 1
                    frontier.next_fetch_at = _now() + timedelta(minutes=15)
                    frontier.last_error = None
        db.commit()

    for row in rows:
        fetch_url.apply_async(
            args=[row["url"], row["kind"], row["depth"]],
            queue=_queue_for(row["kind"]),
        )
    return len(rows)


@app.task(name="fedicrawler.worker.tasks.fetch_url", bind=True, max_retries=None)
def fetch_url(self, url: str, kind: str = "object", depth: int = 0) -> None:
    with SessionLocal() as db:
        previous = db.query(RawObject).filter(RawObject.canonical_url == url).first()
        etag = previous.etag if previous else None
        last_modified = previous.last_modified if previous else None

    try:
        data = fetcher.fetch_json(url, etag=etag, last_modified=last_modified)
    except fetcher.RateLimited as exc:
        _frontier_set_retry(url, 429, str(exc), delay_seconds=exc.retry_after_seconds)
        return

    if data is None:
        _frontier_set_retry(url, None, "fetch returned no JSON")
        return

    status = data.get("_fetched_status", 200)
    if data.get("_not_modified"):
        fetcher.mark_seen(url)
        with SessionLocal() as db:
            if previous:
                previous.fetched_at = _now()
                previous.http_status = status
                previous.etag = data.get("_fetched_etag") or previous.etag
                previous.last_modified = data.get("_fetched_last_modified") or previous.last_modified
            db.commit()
        _frontier_set_success(url, status)
        return

    if data.get("_discard"):
        fetcher.mark_seen(url)
        _frontier_set_success(url, status)
        return

    fetcher.mark_seen(url)

    raw_json = {k: v for k, v in data.items() if not k.startswith("_")}
    etag = data.get("_fetched_etag")
    last_modified = data.get("_fetched_last_modified")
    ct = data.get("_fetched_ct", "")
    sha = _sha256(str(raw_json).encode())
    ap_id = raw_json.get("id")
    obj_type = raw_json.get("type")

    with SessionLocal() as db:
        stmt = pg_insert(RawObject).values(
            canonical_url=url,
            activitypub_id=ap_id,
            host=urlparse(url).netloc.lower(),
            object_type=obj_type,
            fetched_at=_now(),
            http_status=status,
            content_type=ct,
            etag=etag,
            last_modified=last_modified,
            sha256=sha,
            raw_json=raw_json,
        ).on_conflict_do_update(
            index_elements=["canonical_url"],
            set_={
                "activitypub_id": ap_id,
                "object_type": obj_type,
                "http_status": status,
                "content_type": ct,
                "raw_json": raw_json,
                "fetched_at": _now(),
                "etag": etag,
                "last_modified": last_modified,
                "sha256": sha,
            },
        ).returning(RawObject.id)
        raw_id = db.execute(stmt).scalar_one()
        db.commit()

    _frontier_set_success(url, status)
    parse_raw.delay(raw_id, depth=depth)

    # Also discover the instance if new host
    host = extractor.host_from_url(url)
    if host:
        _discover_host_if_new(host)


def _discover_host_if_new(host: str) -> None:
    nodeinfo_url = f"https://{host}/.well-known/nodeinfo"
    if not fetcher.already_seen(nodeinfo_url):
        _schedule_fetch(nodeinfo_url, "nodeinfo", 0, queue="crawl.default")


@app.task(name="fedicrawler.worker.tasks.parse_raw", bind=True, max_retries=3)
def parse_raw(self, raw_object_id: int, depth: int = 0) -> None:
    with SessionLocal() as db:
        raw = db.get(RawObject, raw_object_id)
        if raw is None:
            return
        data: dict[str, Any] = raw.raw_json
        canonical_url: str = raw.canonical_url

    kind = parser.object_type(data)

    if kind == "tombstone":
        _handle_tombstone(data)
        return

    if kind == "actor":
        _handle_actor(data, raw_object_id, depth)
        return

    if kind == "collection":
        _handle_collection(data, depth)
        return

    if kind == "activity":
        _handle_activity(data, raw_object_id, depth)
        return

    if kind == "object":
        vis = visibility.classify(data)
        if _visibility_allowed(vis):
            _handle_post(data, raw_object_id, vis, depth)
        else:
            _discard_raw(raw_object_id)
        return

    # nodeinfo or unknown: try to extract instance metadata
    _maybe_handle_nodeinfo(data, canonical_url)


def _discard_raw(raw_object_id: int) -> None:
    with SessionLocal() as db:
        raw = db.get(RawObject, raw_object_id)
        if raw is not None:
            db.delete(raw)
            db.commit()


def _handle_tombstone(data: dict[str, Any]) -> None:
    obj_id = data.get("id")
    if not obj_id:
        return
    with SessionLocal() as db:
        stmt = pg_insert(Tombstone).values(
            object_id=obj_id,
            deleted_at=_parse_dt(data.get("deleted")),
            seen_at=_now(),
            raw_json=data,
        ).on_conflict_do_update(
            index_elements=["object_id"],
            set_={"seen_at": _now(), "deleted_at": _parse_dt(data.get("deleted")), "raw_json": data},
        )
        db.execute(stmt)
        db.commit()


def _handle_actor(data: dict[str, Any], raw_object_id: int, depth: int) -> None:
    actor_id = data.get("id")
    if not actor_id:
        return

    host = urlparse(actor_id).netloc.lower()
    endpoints = data.get("endpoints") or {}
    icon = data.get("icon") or {}
    image = data.get("image") or {}

    icon_url = icon.get("url") if isinstance(icon, dict) else None
    image_url = image.get("url") if isinstance(image, dict) else None

    with SessionLocal() as db:
        stmt = pg_insert(Actor).values(
            id=actor_id,
            host=host,
            preferred_username=data.get("preferredUsername"),
            display_name=data.get("name"),
            summary_html=data.get("summary"),
            actor_type=data.get("type"),
            url=data.get("url") if isinstance(data.get("url"), str) else None,
            inbox=data.get("inbox"),
            shared_inbox=endpoints.get("sharedInbox") or data.get("sharedInbox"),
            outbox=data.get("outbox"),
            followers_url=data.get("followers"),
            following_url=data.get("following"),
            icon_url=icon_url,
            image_url=image_url,
            bot=data.get("bot"),
            discoverable=data.get("discoverable"),
            indexable=data.get("indexable"),
            first_seen=_now(),
            last_seen=_now(),
            raw_object_id=raw_object_id,
        ).on_conflict_do_update(
            index_elements=["id"],
            set_={
                "display_name": data.get("name"),
                "summary_html": data.get("summary"),
                "icon_url": icon_url,
                "image_url": image_url,
                "last_seen": _now(),
                "raw_object_id": raw_object_id,
            },
        )
        db.execute(stmt)
        db.commit()

    for url, kind, prio in extractor.from_actor(data):
        _schedule_fetch(url, kind, depth + 1, priority=prio)


def _handle_collection(data: dict[str, Any], depth: int) -> None:
    for url, kind, prio in extractor.from_collection(data):
        _schedule_fetch(url, kind, depth + 1, priority=prio)


def _handle_activity(data: dict[str, Any], raw_object_id: int, depth: int) -> None:
    obj = parser.unwrap_activity(data)
    activity_id = data.get("id")
    activity_type = data.get("type")

    if activity_type == "Delete":
        if isinstance(obj, dict):
            _handle_tombstone(obj)
        elif isinstance(obj, str):
            _handle_tombstone({"id": obj, "deleted": data.get("published") or data.get("updated")})
        return

    if activity_type == "Update" and isinstance(obj, dict) and parser.object_type(obj) == "actor":
        _handle_actor(obj, raw_object_id, depth)
        return

    activity_vis = visibility.classify(data)
    if activity_vis != "non_public" and not _visibility_allowed(activity_vis):
        _discard_raw(raw_object_id)
        return

    if activity_type == "Announce":
        target = _first_url(obj)
        if isinstance(obj, dict):
            target = target or obj.get("id")
            obj_vis = visibility.classify(obj)
            if _visibility_allowed(obj_vis):
                _handle_post(obj, raw_object_id, obj_vis, depth)
        if activity_id and isinstance(target, str) and _visibility_allowed(activity_vis):
            with SessionLocal() as db:
                _insert_edge(db, activity_id, target, "announce")
                db.commit()
        if isinstance(target, str):
            _schedule_fetch(target, "object", depth + 1, priority=20)
        return

    if isinstance(obj, dict):
        vis = visibility.classify(obj)
        if vis == "non_public":
            vis = visibility.classify(data)
        if _visibility_allowed(vis):
            _handle_post(obj, raw_object_id, vis, depth)
        else:
            _discard_raw(raw_object_id)
    elif isinstance(obj, str):
        _schedule_fetch(obj, "object", depth + 1, queue="crawl.default")

    for url, kind, prio in extractor.from_object(data):
        _schedule_fetch(url, kind, depth + 1, priority=prio)


def _handle_post(data: dict[str, Any], raw_object_id: int, vis: str, depth: int) -> None:
    post_id = data.get("id")
    if not post_id:
        return

    actor_id = _first_url(data.get("attributedTo"))

    host = urlparse(post_id).netloc.lower()
    content_html = data.get("content")
    content_text = _text_from_html(content_html)

    url_field = data.get("url")
    url_str = url_field if isinstance(url_field, str) else None

    in_reply_to_urls = _urls(data.get("inReplyTo"))
    in_reply_to = in_reply_to_urls[0] if in_reply_to_urls else None

    with SessionLocal() as db:
        if actor_id:
            actor_host = urlparse(actor_id).netloc.lower()
            if actor_host:
                actor_stmt = pg_insert(Actor).values(
                    id=actor_id,
                    host=actor_host,
                    first_seen=_now(),
                    last_seen=_now(),
                ).on_conflict_do_nothing()
                db.execute(actor_stmt)

        stmt = pg_insert(Post).values(
            id=post_id,
            actor_id=actor_id,
            host=host,
            post_type=data.get("type"),
            visibility=vis,
            content_html=content_html,
            content_text=content_text,
            summary=data.get("summary"),
            sensitive=data.get("sensitive"),
            language=_language(data),
            published_at=_parse_dt(data.get("published")),
            updated_at=_parse_dt(data.get("updated")),
            discovered_at=_now(),
            in_reply_to=in_reply_to,
            url=url_str,
            conversation=data.get("conversation") or data.get("context"),
            raw_object_id=raw_object_id,
        ).on_conflict_do_update(
            index_elements=["id"],
            set_={
                "visibility": vis,
                "content_html": content_html,
                "content_text": content_text,
                "summary": data.get("summary"),
                "sensitive": data.get("sensitive"),
                "language": _language(data),
                "updated_at": _parse_dt(data.get("updated")),
                "in_reply_to": in_reply_to,
                "url": url_str,
                "conversation": data.get("conversation") or data.get("context"),
                "raw_object_id": raw_object_id,
            },
        )
        db.execute(stmt)

        db.query(Attachment).filter(Attachment.post_id == post_id).delete(synchronize_session=False)
        db.query(Mention).filter(Mention.post_id == post_id).delete(synchronize_session=False)
        db.query(PostTag).filter(PostTag.post_id == post_id).delete(synchronize_session=False)

        _insert_edges(db, post_id, in_reply_to_urls, data)
        _insert_attachments(db, post_id, data)
        _insert_tags_mentions(db, post_id, data, depth)
        db.commit()

    index_post.delay(post_id)

    for url, kind, prio in extractor.from_object(data):
        _schedule_fetch(url, kind, depth + 1, priority=prio)

    for reply_url in in_reply_to_urls:
        if not fetcher.already_seen(reply_url):
            _schedule_fetch(reply_url, "object", depth + 1, queue="crawl.default")


def _insert_edge(db, source: str, target: str, relation: str) -> None:
    stmt = pg_insert(PostEdge).values(
        source_post_id=source,
        target_post_id=target,
        relation=relation,
        discovered_at=_now(),
    ).on_conflict_do_nothing()
    db.execute(stmt)


def _content_links(html: str | None) -> list[str]:
    if not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    links: list[str] = []
    for anchor in soup.find_all("a"):
        href = anchor.get("href")
        if isinstance(href, str) and href.startswith(("http://", "https://")):
            links.append(href)
    return links


def _insert_edges(db, post_id: str, in_reply_to_urls: list[str], data: dict[str, Any]) -> None:
    for in_reply_to in in_reply_to_urls:
        _insert_edge(db, post_id, in_reply_to, "reply")

    for key in ("quoteUrl", "quoteUri", "quoteURL", "quote"):
        for url in _urls(data.get(key)):
            _insert_edge(db, post_id, url, "quote")

    for link in _content_links(data.get("content")):
        _insert_edge(db, post_id, link, "link")


def _insert_attachments(db, post_id: str, data: dict[str, Any]) -> None:
    for att in _as_list(data.get("attachment")):
        if not isinstance(att, dict):
            continue
        remote_url = att.get("url")
        if not isinstance(remote_url, str):
            continue
        stmt = pg_insert(Attachment).values(
            post_id=post_id,
            remote_url=remote_url,
            media_type=att.get("mediaType"),
            kind=att.get("type"),
            description=att.get("name") or att.get("summary"),
            blurhash=att.get("blurhash"),
            width=att.get("width"),
            height=att.get("height"),
            duration=att.get("duration"),
        ).on_conflict_do_update(
            index_elements=["post_id", "remote_url"],
            set_={
                "media_type": att.get("mediaType"),
                "kind": att.get("type"),
                "description": att.get("name") or att.get("summary"),
                "blurhash": att.get("blurhash"),
                "width": att.get("width"),
                "height": att.get("height"),
                "duration": att.get("duration"),
            },
        )
        db.execute(stmt)


def _upsert_tag_id(db, name: str, kind: str) -> int:
    stmt = pg_insert(Tag).values(name=name, kind=kind).on_conflict_do_update(
        index_elements=["name", "kind"],
        set_={"name": name},
    ).returning(Tag.id)
    return db.execute(stmt).scalar_one()


def _insert_tags_mentions(db, post_id: str, data: dict[str, Any], depth: int) -> None:
    for tag in _as_list(data.get("tag")):
        if not isinstance(tag, dict):
            continue
        tag_type = tag.get("type", "")
        name = tag.get("name") or ""
        href = tag.get("href")

        if tag_type == "Hashtag":
            tag_name = name.lstrip("#").lower()
            if tag_name:
                tag_id = _upsert_tag_id(db, tag_name, "hashtag")
                stmt = pg_insert(PostTag).values(post_id=post_id, tag_id=tag_id).on_conflict_do_nothing()
                db.execute(stmt)
                _insert_edge(db, post_id, f"#{tag_name}", "tag")

        elif tag_type == "Mention":
            if name:
                tag_id = _upsert_tag_id(db, name, "mention")
                stmt = pg_insert(PostTag).values(post_id=post_id, tag_id=tag_id).on_conflict_do_nothing()
                db.execute(stmt)
                _insert_edge(db, post_id, name, "tag")
            if href:
                _insert_edge(db, post_id, href, "mention")
            stmt = pg_insert(Mention).values(
                post_id=post_id,
                actor_id=href,
                href=href,
                name=name,
            ).on_conflict_do_update(
                index_elements=["post_id", "href", "name"],
                set_={"actor_id": href},
            )
            db.execute(stmt)
            if href and not fetcher.already_seen(href):
                _schedule_fetch(href, "actor", depth + 1, queue="crawl.high")

        elif tag_type == "Emoji":
            tag_name = name.strip(":") or name
            if tag_name:
                tag_id = _upsert_tag_id(db, tag_name, "emoji")
                stmt = pg_insert(PostTag).values(post_id=post_id, tag_id=tag_id).on_conflict_do_nothing()
                db.execute(stmt)
                _insert_edge(db, post_id, f":{tag_name}:", "tag")


def _maybe_handle_nodeinfo(data: dict[str, Any], canonical_url: str = "") -> None:
    host = urlparse(canonical_url).netloc.lower() if canonical_url else ""

    links = data.get("links")
    if isinstance(links, list):
        for link in links:
            if isinstance(link, dict) and "nodeinfo" in link.get("rel", ""):
                href = link.get("href")
                if href and not fetcher.already_seen(href):
                    _schedule_fetch(href, "nodeinfo", 0, priority=100, queue="crawl.default")
        return

    software = data.get("software")
    if isinstance(software, dict):
        usage = data.get("usage") or {}
        users = usage.get("users") or {}
        if not host:
            return
        with SessionLocal() as db:
            stmt = pg_insert(Instance).values(
                host=host,
                software_name=software.get("name"),
                software_version=software.get("version"),
                open_registrations=data.get("openRegistrations"),
                total_users=users.get("total"),
                local_posts=usage.get("localPosts"),
                first_seen=_now(),
                last_seen=_now(),
                raw_json=data,
            ).on_conflict_do_update(
                index_elements=["host"],
                set_={
                    "software_name": software.get("name"),
                    "software_version": software.get("version"),
                    "open_registrations": data.get("openRegistrations"),
                    "total_users": users.get("total"),
                    "local_posts": usage.get("localPosts"),
                    "last_seen": _now(),
                    "raw_json": data,
                },
            )
            db.execute(stmt)
            db.commit()
        discover_instance.apply_async(args=[host, software.get("name")], queue="crawl.default")


def _post_index_mapping() -> dict:
    return {
        "mappings": {
            "properties": {
                "id": {"type": "keyword"},
                "actor_id": {"type": "keyword"},
                "host": {"type": "keyword"},
                "visibility": {"type": "keyword"},
                "post_type": {"type": "keyword"},
                "content_text": {"type": "text", "analyzer": "standard"},
                "summary": {"type": "text"},
                "language": {"type": "keyword"},
                "published_at": {"type": "date"},
                "updated_at": {"type": "date"},
                "discovered_at": {"type": "date"},
                "in_reply_to": {"type": "keyword"},
                "url": {"type": "keyword"},
                "tags": {"type": "keyword"},
                "sensitive": {"type": "boolean"},
            }
        }
    }


def _ensure_post_indices(client) -> None:
    for index in ("posts", "posts_public", "posts_unlisted"):
        if not client.indices.exists(index=index):
            client.indices.create(index=index, body=_post_index_mapping())


@app.task(name="fedicrawler.worker.tasks.index_post")
def index_post(post_id: str) -> None:
    from opensearchpy import OpenSearch

    client = OpenSearch([settings.opensearch_url])
    _ensure_post_indices(client)

    with SessionLocal() as db:
        post = db.get(Post, post_id)
        if post is None:
            return
        doc = {
            "id": post.id,
            "actor_id": post.actor_id,
            "host": post.host,
            "visibility": post.visibility,
            "post_type": post.post_type,
            "content_text": post.content_text,
            "content_html": post.content_html,
            "summary": post.summary,
            "sensitive": post.sensitive,
            "language": post.language,
            "published_at": post.published_at.isoformat() if post.published_at else None,
            "updated_at": post.updated_at.isoformat() if post.updated_at else None,
            "discovered_at": post.discovered_at.isoformat() if post.discovered_at else None,
            "in_reply_to": post.in_reply_to,
            "url": post.url,
            "tags": [pt.tag.name for pt in post.post_tags if pt.tag],
        }

    client.index(index="posts", id=post_id, body=doc)
    visibility_index = f"posts_{post.visibility}"
    if post.visibility in {"public", "unlisted"}:
        client.index(index=visibility_index, id=post_id, body=doc)
        other_index = "posts_unlisted" if post.visibility == "public" else "posts_public"
        try:
            client.delete(index=other_index, id=post_id, ignore=[404])
        except Exception:
            logger.debug("could not delete %s from %s", post_id, other_index, exc_info=True)


@app.task(name="fedicrawler.worker.tasks.reindex_posts")
def reindex_posts(limit: int | None = None) -> int:
    with SessionLocal() as db:
        query = db.query(Post.id).order_by(Post.discovered_at.desc())
        if limit is not None:
            query = query.limit(limit)
        post_ids = [row[0] for row in query.all()]

    for post_id in post_ids:
        index_post(post_id)
    return len(post_ids)


@app.task(name="fedicrawler.worker.tasks.download_media")
def download_media(attachment_id: int) -> None:
    from fedicrawler.config import settings
    if not settings.crawler_download_media:
        return
    # Media download implementation goes here when profile enabled


def _queue_for(kind: str) -> str:
    if kind in ("actor",):
        return "crawl.high"
    if kind == "crawl.low":
        return "crawl.low"
    return "crawl.default"


def _schedule_actor_url(url: str | None, priority: int = 50) -> bool:
    if isinstance(url, str) and url.startswith(("http://", "https://")) and not fetcher.already_seen(url):
        _schedule_fetch(url, "actor", 0, priority=priority, queue="crawl.high")
        return True
    return False


def _software_key(software_name: str | None) -> str:
    return (software_name or "").strip().lower()


def _json_get(url: str, headers: dict[str, str], **kwargs) -> Any:
    response = httpx.get(url, headers=headers, timeout=15, follow_redirects=True, **kwargs)
    if response.status_code != 200:
        return None
    try:
        return response.json()
    except Exception:
        return None


def _discover_mastodon_compatible(base: str, host: str, headers: dict[str, str]) -> bool:
    data = _json_get(
        f"{base}/api/v1/directory",
        headers,
        params={"local": "true", "order": "active", "limit": "80"},
    )
    if isinstance(data, list):
        count = sum(1 for acct in data if _schedule_actor_url(acct.get("url") if isinstance(acct, dict) else None))
        logger.info("discover_instance %s: %d accounts from mastodon-compatible directory", host, count)
        return count > 0

    data = _json_get(
        f"{base}/api/v1/timelines/public",
        headers,
        params={"local": "true", "limit": "40"},
    )
    if isinstance(data, list):
        seen: set[str] = set()
        for status in data:
            if not isinstance(status, dict):
                continue
            account = status.get("account") or {}
            url = account.get("url") if isinstance(account, dict) else None
            if isinstance(url, str) and url not in seen:
                seen.add(url)
                _schedule_actor_url(url)
        logger.info("discover_instance %s: %d actors from mastodon-compatible timeline", host, len(seen))
        return bool(seen)
    return False


def _discover_lemmy(base: str, host: str, headers: dict[str, str]) -> bool:
    count = 0
    for endpoint, key in [
        ("/api/v3/community/list", "communities"),
        ("/api/v3/site", "admins"),
    ]:
        data = _json_get(f"{base}{endpoint}", headers, params={"type_": "Local", "sort": "Active", "limit": "50"})
        if not isinstance(data, dict):
            continue
        items = data.get(key) or []
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            nested = item.get("community") or item.get("person") or item
            if isinstance(nested, dict) and _schedule_actor_url(nested.get("actor_id") or nested.get("ap_id")):
                count += 1
    logger.info("discover_instance %s: %d actors/communities from lemmy API", host, count)
    return count > 0


def _discover_peertube(base: str, host: str, headers: dict[str, str]) -> bool:
    count = 0
    for endpoint in ("/api/v1/accounts", "/api/v1/video-channels"):
        data = _json_get(f"{base}{endpoint}", headers, params={"count": "50", "sort": "-createdAt"})
        if not isinstance(data, dict):
            continue
        for item in data.get("data") or []:
            if isinstance(item, dict) and _schedule_actor_url(item.get("url") or item.get("id")):
                count += 1
    logger.info("discover_instance %s: %d actors/channels from peertube API", host, count)
    return count > 0


def _discover_misskey(base: str, host: str, headers: dict[str, str]) -> bool:
    count = 0
    try:
        response = httpx.post(
            f"{base}/api/users",
            headers=headers,
            json={"limit": 50, "origin": "local", "sort": "+follower"},
            timeout=15,
            follow_redirects=True,
        )
        if response.status_code == 200:
            users = response.json()
            if isinstance(users, list):
                for user in users:
                    if not isinstance(user, dict):
                        continue
                    username = user.get("username")
                    if isinstance(username, str):
                        if _schedule_actor_url(f"{base}/users/{username}"):
                            count += 1
    except Exception as exc:
        logger.debug("misskey discovery failed for %s: %s", host, exc)
    logger.info("discover_instance %s: %d actors from misskey API", host, count)
    return count > 0


def _discover_generic(base: str, host: str) -> bool:
    candidates = [
        f"{base}/.well-known/nodeinfo",
        f"{base}/actor",
        f"{base}/actors/instance",
        f"{base}/users/instance.actor",
        f"{base}/relay",
    ]
    for url in candidates:
        _schedule_fetch(url, "actor" if not url.endswith("nodeinfo") else "nodeinfo", 0, priority=10)
    logger.info("discover_instance %s: scheduled %d generic AP candidates", host, len(candidates))
    return True


@app.task(name="fedicrawler.worker.tasks.discover_instance")
def discover_instance(host: str, software_name: str | None = None) -> None:
    """Bootstrap actor discovery using software-specific APIs where available."""
    headers = {"User-Agent": settings.crawler_user_agent}
    base = f"https://{host}"
    software = _software_key(software_name)

    try:
        if software in {"lemmy"} and _discover_lemmy(base, host, headers):
            return
        if software in {"peertube"} and _discover_peertube(base, host, headers):
            return
        if software in {"misskey", "foundkey", "calckey", "firefish", "iceshrimp", "sharkey"} and _discover_misskey(base, host, headers):
            return
        if software in {"mastodon", "pleroma", "akkoma", "pixelfed", "glitchcafe", "hometown"} and _discover_mastodon_compatible(base, host, headers):
            return

        if _discover_mastodon_compatible(base, host, headers):
            return
        if _discover_lemmy(base, host, headers):
            return
        if _discover_peertube(base, host, headers):
            return
        if _discover_misskey(base, host, headers):
            return
        _discover_generic(base, host)
    except Exception as exc:
        logger.debug("discover_instance failed for %s: %s", host, exc)
        _discover_generic(base, host)
