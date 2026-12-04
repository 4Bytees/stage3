# Public search gateway

The gateway listens on port `7000` in both local and multi-host Compose deployments. It runs a
single declarative container (`deploy/gateway/Dockerfile`) with **no shell script**, launching
Nginx directly under Consul Template's native exec mode:

```text
ENTRYPOINT ["consul-template",
            "-template=/etc/consul-template/search_backend.ctmpl:/etc/nginx/conf.d/00_search_backend.conf",
            "-exec=nginx -g 'daemon off;'",
            "-exec-reload-signal=SIGHUP"]
```

`CONSUL_HTTP_ADDR` selects the Consul agent address (default `consul:8500`). Consul Template
includes only passing `search-worker` instances in Nginx's `search_backend` upstream and sends
`SIGHUP` on change. When no instance passes `/ready`, a down sentinel (`127.0.0.1:9 down`) keeps
Nginx configuration valid while preventing unready routing.

| Public route | Behavior |
|---|---|
| `GET /search` | Forwarded to a ready `search-worker` |
| `GET /books/{id}` | Forwarded to a ready `search-worker` |
| `GET /search/filters` | Forwarded to a ready `search-worker` |
| `GET /gateway/health` | Served directly by Nginx (`200 ok`) |
| `/internal/*`, `/ingest*`, `/index*`, `/ready`, `/metrics` | Explicitly denied (`403`); never proxied |
| Any other route | `404` |

The worker response headers `X-Worker-Id`, `X-Node-Host`, and `X-Served-Version` are preserved
and passed to the public client.
