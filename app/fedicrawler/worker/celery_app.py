from celery import Celery

from fedicrawler.config import settings

app = Celery("fedicrawler")

app.conf.update(
    broker_url=settings.celery_broker_url,
    result_backend=settings.celery_result_backend,
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_enable_remote_control=False,
    worker_prefetch_multiplier=1,
    task_routes={
        "fedicrawler.worker.tasks.fetch_url": {"queue": "crawl.default"},
        "fedicrawler.worker.tasks.process_frontier": {"queue": "crawl.default"},
        "fedicrawler.worker.tasks.parse_raw": {"queue": "parse"},
        "fedicrawler.worker.tasks.index_post": {"queue": "index"},
        "fedicrawler.worker.tasks.reindex_posts": {"queue": "index"},
        "fedicrawler.worker.tasks.download_media": {"queue": "media"},
        "fedicrawler.worker.tasks.discover_instance": {"queue": "crawl.default"},
    },
    beat_schedule={
        "process-frontier-every-10s": {
            "task": "fedicrawler.worker.tasks.process_frontier",
            "schedule": 10.0,
            "args": (100,),
        },
    },
    task_queues_max_priority=10,
)

app.autodiscover_tasks(["fedicrawler.worker"])
