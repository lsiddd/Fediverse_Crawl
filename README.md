# Fediverse Crawler

Crawler ActivityPub orientado a grafo para descobrir instancias, atores, posts publicos e unlisted, threads, anexos, tags, mencoes e links a partir de uma fronteira de URLs.

O projeto roda em Docker Compose e usa PostgreSQL como fonte de verdade, Celery/RabbitMQ para processamento assíncrono, Redis para rate limit/deduplicação, OpenSearch para busca textual e Prometheus/Grafana para observabilidade.

## Estado Atual

Implementado:

- Infra Docker Compose com PostgreSQL 17, RabbitMQ 4, Redis 7, OpenSearch 2, API, workers e scheduler.
- Perfis opcionais: `media`, `obs`, `debug`.
- Migrações Alembic automáticas no startup da API.
- `crawl_frontier` como fonte de verdade do agendamento.
- Backoff persistente em `crawl_frontier`.
- ETag / `If-None-Match` e Last-Modified / `If-Modified-Since`.
- Normalização de atores, posts, anexos, tags, mencoes, tombstones e edges.
- Visibilidade: `public`, `unlisted`, `non_public`.
- Parser para `Create`, `Update`, `Delete`, `Tombstone`, `Announce` e objetos comuns.
- Edges: `reply`, `announce`, `quote`, `mention`, `link`, `tag`.
- OpenSearch com índices `posts`, `posts_public`, `posts_unlisted`.
- API de controle e busca.
- `/metrics` Prometheus.
- Testes automatizados com `pytest`.

Ainda parcial:

- `download_media` existe, mas o download real para MinIO ainda esta como placeholder.
- Discovery de instancias tem suporte para familias comuns, mas a Fediverse e heterogenea; novos softwares provavelmente exigirao adapters.
- Observabilidade de workers ainda e principalmente via logs e filas RabbitMQ; a API ja expoe metricas de banco/frontier/HTTP.

## Arquitetura

```
URL seed
  -> crawl_frontier
  -> process_frontier (Celery beat)
  -> fetch_url
  -> raw_objects
  -> parse_raw
  -> actors / posts / attachments / tags / mentions / post_edges / tombstones
  -> index_post
  -> OpenSearch
```

Componentes:

| Componente | Funcao |
|---|---|
| FastAPI | API de controle, busca, healthcheck e metrics |
| Celery | Execucao assíncrona de fetch, parse, index e discovery |
| RabbitMQ | Broker das filas Celery |
| PostgreSQL | Fonte de verdade dos dados brutos e normalizados |
| Redis | Rate limit por host e deduplicação de URLs vistas |
| OpenSearch | Busca textual dos posts |
| Prometheus | Scrape de metricas da API |
| Grafana | Dashboard opcional |
| MinIO | Storage S3 opcional para mídia |

## Estrutura

```
.
├── compose.yaml
├── .env
├── app/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── pytest.ini
│   ├── tests/
│   └── fedicrawler/
│       ├── api/main.py
│       ├── config.py
│       ├── crawler/
│       │   ├── extractor.py
│       │   ├── fetcher.py
│       │   ├── parser.py
│       │   └── visibility.py
│       ├── db/
│       │   ├── engine.py
│       │   └── models.py
│       ├── migrations/
│       └── worker/
│           ├── celery_app.py
│           └── tasks.py
├── db/init/
└── ops/prometheus.yml
```

## Requisitos

- Docker
- Docker Compose plugin
- Portas locais livres:
  - API: `8000`
  - PostgreSQL: `5432`
  - RabbitMQ: `5672`, management `15672`
  - Redis: `6379`
  - OpenSearch: `9200`, `9600`
  - Prometheus: `9090` se usar profile `obs`
  - Grafana: `3000` se usar profile `obs`
  - MinIO: `9000`, console `9001` se usar profile `media`

## Configuração

As variáveis de ambiente ficam em `.env`.

Principais variáveis:

```env
DATABASE_URL=postgresql+psycopg://fediverse:fediverse_dev_password@postgres:5432/fediverse
CELERY_BROKER_URL=amqp://fediverse:rabbitmq_dev_password@rabbitmq:5672/fediverse
CELERY_RESULT_BACKEND=redis://redis:6379/1
REDIS_URL=redis://redis:6379/0
OPENSEARCH_URL=http://opensearch:9200

CRAWLER_USER_AGENT=FediverseCrawler/0.1 (+mailto:research@localhost)
CRAWLER_MAX_PER_HOST_PER_MINUTE=20
CRAWLER_FETCH_TIMEOUT_SECONDS=20
CRAWLER_MAX_DEPTH=3
CRAWLER_ALLOW_UNLISTED=true
CRAWLER_DOWNLOAD_MEDIA=false
```

Recomendado antes de crawling real:

- Ajuste `CRAWLER_USER_AGENT` para algo identificavel e com contato valido.
- Comece com `CRAWLER_MAX_DEPTH=2` ou `3`.
- Mantenha `CRAWLER_MAX_PER_HOST_PER_MINUTE` conservador.

## Subir o Ambiente

Core completo:

```bash
docker compose up -d --build
```

Somente API e dependencias:

```bash
docker compose up -d --build api
```

Workers/scheduler:

```bash
docker compose up -d --build scheduler crawl_worker parse_worker index_worker
```

Observabilidade:

```bash
docker compose --profile obs up -d prometheus grafana
```

Mídia:

```bash
docker compose --profile media up -d minio minio_init media_worker
```

Debug:

```bash
docker compose --profile debug up -d flower opensearch_dashboards
```

## URLs Locais

| Servico | URL |
|---|---|
| API | http://127.0.0.1:8000 |
| API health | http://127.0.0.1:8000/health |
| API metrics | http://127.0.0.1:8000/metrics |
| OpenSearch | http://127.0.0.1:9200 |
| RabbitMQ Management | http://127.0.0.1:15672 |
| Prometheus | http://127.0.0.1:9090 |
| Grafana | http://127.0.0.1:3000 |
| Flower | http://127.0.0.1:5555 |
| OpenSearch Dashboards | http://127.0.0.1:5601 |
| MinIO | http://127.0.0.1:9001 |

Credenciais dev padrão:

- RabbitMQ: `fediverse` / `rabbitmq_dev_password`
- PostgreSQL: `fediverse` / `fediverse_dev_password`
- Grafana: `admin` / `grafana_dev_password`
- MinIO: `minio` / `minio_dev_password`

## API

### Health

```bash
curl -fsS http://127.0.0.1:8000/health
```

Resposta esperada:

```json
{"status":"ok","db":"ok","opensearch":"ok","rabbitmq":"ok"}
```

### Seeds

Adiciona instancias ao discovery. O endpoint grava NodeInfo na frontier e dispara discovery inicial.

```bash
curl -fsS -X POST http://127.0.0.1:8000/seeds \
  -H 'Content-Type: application/json' \
  -d '{"hosts":["mastodon.social","fosstodon.org"]}'
```

Resposta:

```json
{"queued":["mastodon.social","fosstodon.org"]}
```

Para carregar um arquivo newline-delimited com hosts ou URLs completas:

```bash
docker compose exec -T api python -m fedicrawler seed-file - < servers_list.txt
```

Dentro do container, tambem pode ser usado com um caminho de arquivo:

```bash
python -m fedicrawler seed-file /path/to/servers_list.txt
```

### Stats

```bash
curl -fsS http://127.0.0.1:8000/stats
```

Exemplo:

```json
{
  "actors": 3844,
  "posts_public": 243,
  "posts_unlisted": 49,
  "posts_total": 292,
  "raw_objects": 6881,
  "frontier_size": 0
}
```

### Buscar Posts

Busca agregada:

```bash
curl -fsS 'http://127.0.0.1:8000/search?q=hello&size=5'
```

Somente públicos:

```bash
curl -fsS 'http://127.0.0.1:8000/search?q=hello&visibility=public&size=5'
```

Somente unlisted:

```bash
curl -fsS 'http://127.0.0.1:8000/search?q=hello&visibility=unlisted&size=5'
```

### Consultar Ator

IDs ActivityPub contem `/`, então use URL encoding quando chamar manualmente.

```bash
curl -fsS 'http://127.0.0.1:8000/actors/https%3A%2F%2Fexample.test%2Fusers%2Falice'
```

### Consultar Post

```bash
curl -fsS 'http://127.0.0.1:8000/posts/https%3A%2F%2Fexample.test%2Fusers%2Falice%2Fstatuses%2F1'
```

Inclui edges de saída:

```json
{
  "id": "...",
  "actor_id": "...",
  "visibility": "public",
  "content_text": "...",
  "edges": [
    {"target_post_id": "...", "relation": "reply"}
  ]
}
```

## Como o Crawling Funciona

### 1. Frontier

A tabela `crawl_frontier` e a fonte de verdade de URLs pendentes:

- `url`: URL canonical da tarefa.
- `kind`: `nodeinfo`, `actor`, `collection`, `object`.
- `host`: host extraido da URL.
- `priority`: prioridade maior primeiro.
- `depth`: profundidade do crawl.
- `next_fetch_at`: quando a URL pode ser buscada.
- `attempts`: tentativas acumuladas.
- `last_status`: ultimo status HTTP persistido.
- `last_error`: ultimo erro persistido.

Ver frontier:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse \
  -c "select host, kind, count(*) from crawl_frontier group by host, kind order by count desc;"
```

Ver URLs prontas:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse \
  -c "select count(*) from crawl_frontier where next_fetch_at <= now();"
```

### 2. Scheduler

Celery beat roda `process_frontier` a cada 10 segundos.

`process_frontier`:

- Seleciona URLs com `next_fetch_at <= now()`.
- Usa `FOR UPDATE SKIP LOCKED`.
- Incrementa `attempts`.
- Move `next_fetch_at` para uma janela temporaria.
- Enfileira `fetch_url` na fila adequada.

### 3. Fetch

`fetch_url`:

- Aplica rate limit por host via Redis.
- Usa ETag e Last-Modified se ja houver `raw_objects`.
- Remove a URL da frontier em sucesso, `304`, `404`, `410`, conteudo nao JSON ou descarte.
- Reagenda com backoff em falha transitória.
- Salva JSON bruto em `raw_objects`.
- Enfileira `parse_raw`.

### 4. Parse

`parse_raw`:

- Detecta tipo via `type`.
- Normaliza atores, posts, tags, mencoes, anexos, tombstones e edges.
- Descarta objetos `non_public`.
- Agenda novas URLs na frontier.

### 5. Index

`index_post`:

- Indexa no índice agregado `posts`.
- Indexa tambem em `posts_public` ou `posts_unlisted`.
- Remove o documento do índice de visibilidade oposta quando necessario.

## Filas Celery

| Fila | Uso |
|---|---|
| `crawl.high` | atores |
| `crawl.default` | nodeinfo, objetos, colecoes, frontier |
| `crawl.low` | reservado para baixa prioridade |
| `parse` | normalização |
| `index` | OpenSearch |
| `media` | download de mídia, quando implementado/ativado |

Ver filas:

```bash
docker compose exec -T rabbitmq rabbitmqctl list_queues -p fediverse \
  name messages_ready messages_unacknowledged
```

Limpar filas de desenvolvimento:

```bash
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse crawl.default
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse crawl.high
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse parse
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse index
```

## Banco de Dados

Entrar no psql:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse
```

Listar tabelas:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse -c '\dt'
```

Contagens principais:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse -c "
select 'raw_objects' as table, count(*) from raw_objects
union all select 'actors', count(*) from actors
union all select 'posts', count(*) from posts
union all select 'frontier', count(*) from crawl_frontier;
"
```

Posts por visibilidade:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse \
  -c "select visibility, count(*) from posts group by visibility;"
```

Edges por tipo:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse \
  -c "select relation, count(*) from post_edges group by relation order by count desc;"
```

## OpenSearch

Índices:

- `posts`: agregado.
- `posts_public`: apenas posts publicos.
- `posts_unlisted`: apenas posts unlisted.

Ver índices:

```bash
curl -fsS 'http://127.0.0.1:9200/_cat/indices/posts*?h=index,status,docs.count'
```

Contar documentos:

```bash
curl -fsS http://127.0.0.1:9200/posts/_count
curl -fsS http://127.0.0.1:9200/posts_public/_count
curl -fsS http://127.0.0.1:9200/posts_unlisted/_count
```

Reindexar a partir do PostgreSQL:

```bash
docker compose exec -T api python -c "from fedicrawler.worker.tasks import reindex_posts; print(reindex_posts())"
```

Reindexar só uma amostra:

```bash
docker compose exec -T api python -c "from fedicrawler.worker.tasks import reindex_posts; print(reindex_posts(100))"
```

## Observabilidade

### Metrics da API

```bash
curl -fsS http://127.0.0.1:8000/metrics
```

Metricas customizadas:

- `fedicrawler_actors_total`
- `fedicrawler_posts_total{visibility="public|unlisted"}`
- `fedicrawler_raw_objects_total`
- `fedicrawler_frontier_total{host,kind}`
- `fedicrawler_frontier_ready_total`
- `fedicrawler_http_requests_total{method,path,status}`
- `fedicrawler_http_request_duration_seconds`

### Prometheus

Subir:

```bash
docker compose --profile obs up -d prometheus
```

Ver targets:

```bash
curl -fsS 'http://127.0.0.1:9090/api/v1/targets'
```

Query `up`:

```bash
curl -fsS 'http://127.0.0.1:9090/api/v1/query?query=up'
```

### Grafana

Subir:

```bash
docker compose --profile obs up -d grafana
```

Acesse http://127.0.0.1:3000.

Adicione Prometheus como datasource:

```text
http://prometheus:9090
```

## Testes

Rodar dentro do container:

```bash
docker compose exec -T api pytest -q
```

Rodar um arquivo:

```bash
docker compose exec -T api pytest -q tests/test_visibility.py
```

Rodar validação de sintaxe:

```bash
docker compose exec -T api python -m compileall fedicrawler tests
```

Cobertura atual:

- Visibility public/unlisted/non_public.
- Discovery Lemmy, PeerTube e fallback generico.
- Frontier scheduling.
- Criação de índices OpenSearch.

## Desenvolvimento Local

O caminho recomendado e desenvolver dentro do Compose, porque a app depende de PostgreSQL, RabbitMQ, Redis e OpenSearch.

Reconstruir app:

```bash
docker compose up -d --build api scheduler crawl_worker parse_worker index_worker
```

Ver logs:

```bash
docker compose logs -f api
docker compose logs -f crawl_worker parse_worker index_worker scheduler
```

Entrar no container:

```bash
docker compose exec api sh
```

Executar Python avulso:

```bash
docker compose exec -T api python -c "from fedicrawler.config import settings; print(settings.database_url)"
```

## Migrações

Alembic esta configurado em `app/alembic.ini`.

A API roda automaticamente:

```bash
alembic upgrade head
```

antes de iniciar o Uvicorn.

Rodar manualmente:

```bash
docker compose exec -T api alembic upgrade head
```

Ver revisão atual:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse \
  -c "select * from alembic_version;"
```

Criar nova migração manualmente:

```bash
docker compose exec -T api alembic revision -m "descricao"
```

## Politica de Visibilidade

O crawler aplica esta regra:

| Visibilidade | Acao |
|---|---|
| `public` | salva raw, normaliza, indexa |
| `unlisted` | salva raw, normaliza, indexa em índice separado |
| `non_public` | descarta imediatamente |

Classificacao:

- `Public` em `to`: `public`
- `Public` em `cc`: `unlisted`
- sem `Public`: `non_public`

Recipients podem ser strings ou objetos com `id`/`href`.

## Discovery de Instancias

O fluxo começa por:

```text
https://HOST/.well-known/nodeinfo
```

Quando encontra o documento NodeInfo final, salva em `instances` e chama `discover_instance(host, software_name)`.

Adapters atuais:

- Mastodon-compatible: `/api/v1/directory`, `/api/v1/timelines/public`
- Lemmy: `/api/v3/community/list`, `/api/v3/site`
- PeerTube: `/api/v1/accounts`, `/api/v1/video-channels`
- Misskey-compatible: `/api/users`
- Generic ActivityPub: candidatos comuns como `/actor`, `/actors/instance`, `/relay`

## Rate Limit e Backoff

Rate limit por host usa Redis:

```text
ratelimit:{host}
```

Deduplicação temporária usa:

```text
seen:{sha1(url)}
```

Backoff persistente fica em `crawl_frontier.next_fetch_at`.

Se uma URL fica falhando:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse -c "
select url, attempts, last_status, last_error, next_fetch_at
from crawl_frontier
where last_error is not null
order by attempts desc
limit 20;
"
```

## Operacoes Comuns

### Pausar crawling sem derrubar banco/API

```bash
docker compose stop scheduler crawl_worker parse_worker index_worker
```

### Retomar crawling

```bash
docker compose up -d scheduler crawl_worker parse_worker index_worker
```

### Pausar tudo

```bash
docker compose stop
```

### Remover containers sem apagar volumes

```bash
docker compose down
```

### Remover tudo, incluindo dados

```bash
docker compose down -v
```

Use `down -v` com cuidado: apaga PostgreSQL, Redis, RabbitMQ, OpenSearch e demais volumes.

## Troubleshooting

### API nao sobe

Ver logs:

```bash
docker compose logs --no-color --tail=200 api
```

Checar health dos serviços:

```bash
docker compose ps
```

### Migração falhou

Ver revisão:

```bash
docker compose exec -T postgres psql -U fediverse -d fediverse -c "select * from alembic_version;"
```

Ver logs da API:

```bash
docker compose logs --no-color --tail=200 api
```

### Workers nao consomem

Ver filas:

```bash
docker compose exec -T rabbitmq rabbitmqctl list_queues -p fediverse \
  name messages_ready messages_unacknowledged
```

Ver logs:

```bash
docker compose logs --no-color --tail=200 crawl_worker parse_worker index_worker scheduler
```

### OpenSearch sem documentos

Confirme índices:

```bash
curl -fsS 'http://127.0.0.1:9200/_cat/indices/posts*?h=index,status,docs.count'
```

Reindexe:

```bash
docker compose exec -T api python -c "from fedicrawler.worker.tasks import reindex_posts; print(reindex_posts())"
```

### Prometheus nao ve API

Ver targets:

```bash
curl -fsS 'http://127.0.0.1:9090/api/v1/targets'
```

Ver se `/metrics` responde:

```bash
curl -fsS http://127.0.0.1:8000/metrics
```

### Crawl cresce demais

Pausar workers:

```bash
docker compose stop scheduler crawl_worker
```

Reduza em `.env`:

```env
CRAWLER_MAX_DEPTH=2
CRAWLER_MAX_PER_HOST_PER_MINUTE=10
```

Recrie:

```bash
docker compose up -d --build api scheduler crawl_worker
```

Limpar filas antigas, se for ambiente de desenvolvimento:

```bash
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse crawl.default
docker compose exec -T rabbitmq rabbitmqctl purge_queue -p fediverse crawl.high
```

## Boas Praticas

- Use seeds pequenos e aumente gradualmente.
- Mantenha user-agent identificavel.
- Monitore `crawl_frontier`, filas RabbitMQ e taxa de posts normalizados.
- Evite `CRAWLER_MAX_DEPTH` alto em instancias grandes.
- Antes de mudar parser ou schema, rode `pytest -q`.
- Depois de mudar indexação, rode `reindex_posts`.
- Para experimento reprodutivel, registre `.env`, seeds e timestamp do crawl.

## Limites Conhecidos

- Download de mídia para MinIO ainda nao esta implementado.
- Workers rodam como root no container, aceitavel em dev mas nao ideal em produção.
- Discovery generico e heurístico.
- Algumas implementações ActivityPub usam formatos proprietários que podem exigir novos adapters.
- Deduplicação em Redis e temporária; a deduplicação persistente principal vem de constraints no PostgreSQL.

## Comandos de Sanidade

```bash
docker compose config --quiet
docker compose up -d --build api
curl -fsS http://127.0.0.1:8000/health
docker compose exec -T api pytest -q
curl -fsS 'http://127.0.0.1:9200/_cat/indices/posts*?h=index,status,docs.count'
curl -fsS http://127.0.0.1:8000/metrics
```
