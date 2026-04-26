from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+psycopg://fediverse:fediverse_dev_password@postgres:5432/fediverse"
    celery_broker_url: str = "amqp://fediverse:rabbitmq_dev_password@rabbitmq:5672/fediverse"
    celery_result_backend: str = "redis://redis:6379/1"
    redis_url: str = "redis://redis:6379/0"
    opensearch_url: str = "http://opensearch:9200"

    s3_endpoint_url: str = "http://minio:9000"
    s3_bucket: str = "fediverse-media"
    s3_access_key_id: str = "minio"
    s3_secret_access_key: str = "minio_dev_password"

    crawler_user_agent: str = "FediverseCrawler/0.1 (+mailto:research@localhost)"
    crawler_max_per_host_per_minute: int = 20
    crawler_fetch_timeout_seconds: int = 20
    crawler_max_depth: int = 3
    crawler_allow_unlisted: bool = True
    crawler_download_media: bool = False


settings = Settings()
