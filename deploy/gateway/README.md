# Public search gateway

The gateway listens on port `7000` in both local Compose designs. Worker HTTP ports are
available only on the Compose network; Consul Template includes only passing `search-worker`
instances in the Nginx `search_backend` upstream. A down sentinel is rendered when no instance
passes `/ready`, so Nginx remains valid but cannot route a search request.

| Public route | Worker route |
|---|---|
| `GET /search` | `GET /search` |
| `GET /books/{id}` | `GET /books/{id}` |
| `GET /search/filters` | `GET /search/filters` |
| `GET /gateway/health` | Served by Nginx; does not depend on a worker |

All other routes return `404`. Requests for `/internal/*`, `/ready`, and `/metrics` return
`403` explicitly and are never forwarded. The worker response headers `X-Worker-Id`,
`X-Node-Host`, and `X-Served-Version` are passed to the public client.
