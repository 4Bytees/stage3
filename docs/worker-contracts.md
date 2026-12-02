# Contratos del worker (Bloque 1)

Un único JAR (`worker.jar`) hace de crawler, indexador y buscador según `ROLES`. Este documento es lo que
necesitan los otros bloques (Design A/B, Nginx/Consul, benchmarks).

## Variables de entorno

| Variable | Defecto | Significado |
|---|---|---|
| `NODE_ID` | hostname | Identificador del nodo en logs, ledger, cabeceras y `/whoami` |
| `ROLES` | `crawl,index,search` | Roles iniciales. Un nombre desconocido aborta el arranque |
| `PORT` | 7000 | Puerto HTTP |
| `ACTIVEMQ_URL` | `tcp://localhost:61616` | Broker (fuera del worker) |
| `HZ_CLUSTER_NAME` | `stage3` | Nombre del clúster Hazelcast |
| `HZ_MEMBERS` | vacío | Semillas `host[:puerto]` separadas por comas (TCP-IP). Incluye todos los workers |
| `HZ_PORT` / `HZ_PORT_AUTO_INCREMENT` | 5701 / false | Puerto del miembro; auto-increment solo para varios nodos en una máquina |
| `HZ_INTERFACE`, `HZ_PUBLIC_ADDRESS` | vacío | Para elegir red o publicar dirección tras NAT/Docker |
| `HZ_BACKUP_COUNT` | 1 | Backups síncronos por partición |
| `HZ_HEARTBEAT_SECONDS` / `HZ_MAX_NO_HEARTBEAT_SECONDS` | 2 / 15 | Velocidad de detección de caídas |
| `HZ_CP_MEMBER_COUNT` | 0 | 0 disables CP; values 1 or 2 are rejected; clustered CP uses the same value (at least 3) for member count and group size |
| `DOCUMENT_STORE` | `hazelcast` | `hazelcast` (IMap con backups) o `file` (disco local, `DATALAKE_PATH`) |
| `INDEX_BACKEND` | `local-sqlite` | Backend de índice SPI: `local-sqlite` (Diseño A) o `hazelcast` (Diseño B) |
| `HZ_INDEX_BACKUP_COUNT` | `HZ_BACKUP_COUNT` (1) | Backups síncronos (`>= 1`) de los `IMap` del índice en Diseño B |
| `HZ_INDEX_MIN_MEMBERS` | 1 | Mínimo de miembros del clúster exigidos por `/ready` en Diseño B |
| `HZ_INDEX_REQUIRE_CLUSTER_SAFE` | `true` | Si es `true`, `/ready` exige `isClusterSafe()` además de `isLocalMemberSafe()` |
| `HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS` | `true` | Si es `true`, `/ready` devuelve 503 tras pérdida real de particiones hasta rebuild |
| `HZ_INDEX_MAP_PREFIX` | `hz-idx` | Prefijo de los mapas distribuidos del índice en Diseño B (`hz-idx-*`) |
| `SQLITE_DB_PATH` / `SQLITE_READ_POOL` | `./data/index.db` / 4 | SQLite local y conexiones de solo lectura persistentes |
| `GUTENBERG_URL_TEMPLATE` | URL de Gutenberg | Plantilla con `%d` (útil para un mirror o para tests) |
| `CRAWL_LEASE_MS` / `CRAWL_MAX_ATTEMPTS` | 120000 / 3 | Lease de una tarea de crawl y reintentos |
| `TRACE_SEARCH` | false | Registra cada `/search` en el ledger (o cabecera `X-Trace: 1`) |
| `READY_STRICT` | true | `/ready` da 503 si el índice local va por detrás de la versión publicada |

## Endpoints

| Método y ruta | Rol | Notas |
|---|---|---|
| `POST /ingest/{id}` | crawl | 202 encolado / 200 `already_downloaded`; 400 id inválido; 503 si el rol está apagado |
| `GET /ingest/status/{id}`, `/ingest/list`, `/ingest/tasks` | crawl | Estado, lista de documentos y cola |
| `GET /search?q=`, `/search/filters`, `/books/{id}` | search | Mismos códigos que Stage 2 (400/404/200) |
| `POST /internal/index/update/{id}`, `POST /internal/index/rebuild`, `GET /internal/index/status` | index | 409 si ya hay un rebuild |
| `GET /health` | todos | Liveness |
| `GET /ready` | todos | 200/503; incluye `servedIndexVersion` vs `publishedIndexVersion` |
| `GET /whoami` | todos | nodeId, roles, backend, versión de índice, tareas ejecutadas aquí, clúster |
| `GET /internal/roles`, `POST/PUT /internal/roles?roles=crawl,index[&node=X]` | todos | Cambio de roles en caliente (sin recompilar ni reiniciar). Con `node=` se escribe la asignación y el otro nodo la aplica |
| `GET /internal/index/partitions` | todos | Diagnóstico del índice distribuido Diseño B (particiones por miembro, lecturas locales/remotas, rebalanceo, backups) |
| `GET /internal/cluster` | todos | Miembros Hazelcast |
| `GET /internal/ledger?type=&node=&limit=`, `GET /internal/ledger/matrix` | todos | Evidencia de qué nodo ejecutó qué tarea |

Cada respuesta lleva `X-Request-Id` y `X-Node-Id`. Cada línea de log lleva `nodeId`, y `taskId` cuando
ocurre dentro de una tarea (crawl/index/search trazado).

## Coordinación (qué estructura hace qué)

* **Cola de crawl**: `IMap<bookId, CrawlTask>`. `putIfAbsent` evita duplicados; reclamar = `replace` (CAS)
  PENDING→CLAIMED con *lease*; si el nodo muere, otro reclama tras `CRAWL_LEASE_MS`.
* **Documentos**: `DocumentStore` (Hazelcast con backups, o fichero). Sustituye al datalake con bind mount.
* **Outbox** de `BookDownloaded` (flag `published` en el documento) y de `BookIndexed` (mapa `book-indexed-outbox`).
* **Escritor de índice**: lock con lease + contador de versión por CAS (sin CP).
* **Ledger**: `IMap<taskId, LedgerEntry>` acotado (LRU, `LEDGER_MAX_ENTRIES`).

## SPI para los Designs A/B

`IndexBackendFactory` (ServiceLoader, `META-INF/services`) crea un `IndexBackend` con `IndexWriter` y
`SearchBackend`. Para enchufar Design B basta un módulo nuevo con su factory y `INDEX_BACKEND=<nombre>`; el
worker no cambia. `SearchBackend.servedVersion()` alimenta `/ready`.
