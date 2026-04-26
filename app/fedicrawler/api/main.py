import logging
import time
from contextlib import asynccontextmanager
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Query, Request, Response
from kombu import Connection
from opensearchpy import OpenSearch
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from pydantic import BaseModel
from sqlalchemy import func, text

from fedicrawler.config import settings
from fedicrawler.db.engine import SessionLocal
from fedicrawler.db.models import Actor, CrawlFrontier, Post, RawObject
from fedicrawler.worker.tasks import discover_instance, schedule_url

logger = logging.getLogger(__name__)

INDEX = "posts"
INDEX_PUBLIC = "posts_public"
INDEX_UNLISTED = "posts_unlisted"
POST_INDICES = (INDEX, INDEX_PUBLIC, INDEX_UNLISTED)

METRIC_ACTORS = Gauge("fedicrawler_actors_total", "Total normalized actors")
METRIC_POSTS = Gauge("fedicrawler_posts_total", "Total normalized posts by visibility", ["visibility"])
METRIC_RAW_OBJECTS = Gauge("fedicrawler_raw_objects_total", "Total raw ActivityPub objects")
METRIC_FRONTIER = Gauge("fedicrawler_frontier_total", "Frontier URLs by host and kind", ["host", "kind"])
METRIC_FRONTIER_READY = Gauge("fedicrawler_frontier_ready_total", "Ready frontier URLs")
METRIC_HTTP_REQUESTS = Counter(
    "fedicrawler_http_requests_total",
    "HTTP requests by method, path, and status",
    ["method", "path", "status"],
)
METRIC_HTTP_LATENCY = Histogram(
    "fedicrawler_http_request_duration_seconds",
    "HTTP request latency by method and path",
    ["method", "path"],
)


def _os_client() -> OpenSearch:
    return OpenSearch([settings.opensearch_url])


def _post_mapping() -> dict:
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


def _ensure_indices() -> None:
    client = _os_client()
    for index in POST_INDICES:
        if not client.indices.exists(index=index):
            client.indices.create(index=index, body=_post_mapping())
            logger.info("created OpenSearch index: %s", index)


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        _ensure_indices()
    except Exception as exc:
        logger.warning("could not ensure OpenSearch index: %s", exc)
    yield


app = FastAPI(title="Fediverse Crawler", lifespan=lifespan)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.monotonic()
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", request.url.path)
    elapsed = time.monotonic() - start
    METRIC_HTTP_REQUESTS.labels(request.method, path, str(response.status_code)).inc()
    METRIC_HTTP_LATENCY.labels(request.method, path).observe(elapsed)
    return response


# ── health ──────────────────────────────────────────────────────────────────

@app.get("/health")
def health():
    status: dict = {"status": "ok"}

    try:
        with SessionLocal() as db:
            db.execute(text("SELECT 1"))
        status["db"] = "ok"
    except Exception as exc:
        status["db"] = str(exc)
        status["status"] = "degraded"

    try:
        _os_client().cluster.health()
        status["opensearch"] = "ok"
    except Exception as exc:
        status["opensearch"] = str(exc)
        status["status"] = "degraded"

    try:
        with Connection(settings.celery_broker_url, connect_timeout=3) as conn:
            conn.ensure_connection(max_retries=1)
        status["rabbitmq"] = "ok"
    except Exception as exc:
        status["rabbitmq"] = str(exc)
        status["status"] = "degraded"

    return status


# ── stats ────────────────────────────────────────────────────────────────────

@app.get("/stats")
def stats():
    with SessionLocal() as db:
        actors = db.query(func.count(Actor.id)).scalar()
        posts_public = db.query(func.count(Post.id)).filter(Post.visibility == "public").scalar()
        posts_unlisted = db.query(func.count(Post.id)).filter(Post.visibility == "unlisted").scalar()
        raw_objects = db.query(func.count(RawObject.id)).scalar()
        frontier_size = db.query(func.count(CrawlFrontier.url)).scalar()

    return {
        "actors": actors,
        "posts_public": posts_public,
        "posts_unlisted": posts_unlisted,
        "posts_total": posts_public + posts_unlisted,
        "raw_objects": raw_objects,
        "frontier_size": frontier_size,
    }


@app.get("/metrics")
def metrics():
    with SessionLocal() as db:
        METRIC_ACTORS.set(db.query(func.count(Actor.id)).scalar() or 0)
        METRIC_POSTS.labels("public").set(
            db.query(func.count(Post.id)).filter(Post.visibility == "public").scalar() or 0
        )
        METRIC_POSTS.labels("unlisted").set(
            db.query(func.count(Post.id)).filter(Post.visibility == "unlisted").scalar() or 0
        )
        METRIC_RAW_OBJECTS.set(db.query(func.count(RawObject.id)).scalar() or 0)
        METRIC_FRONTIER.clear()
        for host, kind, count in (
            db.query(CrawlFrontier.host, CrawlFrontier.kind, func.count(CrawlFrontier.url))
            .group_by(CrawlFrontier.host, CrawlFrontier.kind)
            .all()
        ):
            METRIC_FRONTIER.labels(host or "", kind or "").set(count or 0)
        ready = db.execute(
            text("SELECT count(*) FROM crawl_frontier WHERE next_fetch_at <= now()")
        ).scalar()
        METRIC_FRONTIER_READY.set(ready or 0)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# ── seeds ────────────────────────────────────────────────────────────────────

class SeedRequest(BaseModel):
    hosts: list[str]


def _normalize_seed_host(value: str) -> str | None:
    raw = value.strip()
    if not raw:
        return None
    parsed = urlparse(raw if "://" in raw else f"//{raw}")
    host = parsed.netloc.lower().strip()
    return host or None


@app.post("/seeds")
def seed(req: SeedRequest):
    queued: list[str] = []

    for raw_host in req.hosts:
        host = _normalize_seed_host(raw_host)
        if not host:
            continue

        nodeinfo_url = f"https://{host}/.well-known/nodeinfo"
        schedule_url(nodeinfo_url, "nodeinfo", depth=0, priority=100)
        discover_instance.apply_async(args=[host], queue="crawl.default")

        queued.append(host)

    return {"queued": queued}


# ── actor lookup ─────────────────────────────────────────────────────────────

@app.get("/actors/{actor_id:path}")
def get_actor(actor_id: str):
    with SessionLocal() as db:
        actor = db.get(Actor, actor_id)
        if actor is None:
            raise HTTPException(status_code=404, detail="actor not found")
        return {
            "id": actor.id,
            "host": actor.host,
            "preferred_username": actor.preferred_username,
            "display_name": actor.display_name,
            "actor_type": actor.actor_type,
            "url": actor.url,
            "outbox": actor.outbox,
            "bot": actor.bot,
            "first_seen": actor.first_seen,
            "last_seen": actor.last_seen,
        }


# ── post lookup ───────────────────────────────────────────────────────────────

@app.get("/posts/{post_id:path}")
def get_post(post_id: str):
    with SessionLocal() as db:
        post = db.get(Post, post_id)
        if post is None:
            raise HTTPException(status_code=404, detail="post not found")
        edges = [
            {"target_post_id": edge.target_post_id, "relation": edge.relation}
            for edge in post.out_edges
        ]
        return {
            "id": post.id,
            "actor_id": post.actor_id,
            "host": post.host,
            "visibility": post.visibility,
            "post_type": post.post_type,
            "content_text": post.content_text,
            "summary": post.summary,
            "sensitive": post.sensitive,
            "language": post.language,
            "published_at": post.published_at,
            "in_reply_to": post.in_reply_to,
            "url": post.url,
            "edges": edges,
        }


# ── search ────────────────────────────────────────────────────────────────────

@app.get("/search")
def search(
    q: str = Query(..., min_length=1),
    size: int = Query(default=20, le=100),
    visibility: str | None = Query(default=None),
):
    body: dict = {
        "query": {
            "bool": {
                "must": [{"match": {"content_text": q}}],
                "filter": [],
            }
        },
        "sort": [{"published_at": {"order": "desc"}}],
        "size": size,
    }

    if visibility:
        body["query"]["bool"]["filter"].append({"term": {"visibility": visibility}})

    index = INDEX
    if visibility == "public":
        index = INDEX_PUBLIC
    elif visibility == "unlisted":
        index = INDEX_UNLISTED

    try:
        resp = _os_client().search(index=index, body=body)
        hits = resp["hits"]["hits"]
        return {
            "total": resp["hits"]["total"]["value"],
            "results": [h["_source"] for h in hits],
        }
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))
