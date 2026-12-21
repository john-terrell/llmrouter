# llmrouter

Least-busy OpenAI-compatible router for a fleet of inference engines. One tiny
binary in front of the engines, so clients point at a single address.

```
clients ──> VIP (floats between hosts)
              ├── llmrouter (host A) ──> engine (host A)
              └── llmrouter (host B) ──> engine (host B)
```

Each host runs one engine and one router. A floating VIP (e.g. keepalived)
moves to whichever host is healthy; if the VIP host loses its engine, its
router simply routes everything to the other host. The router itself is
stateless and host-agnostic — everything deployment-specific (upstream
addresses, API key, listen port) comes from the environment.

## Behavior

- **Routing:** designed for a fleet where every upstream serves the same
  model(s), so the decisions are capacity and load: upstreams with a free
  configured slot (`?slots=N`) win, fewest in-flight among them; a fully-held
  upstream is used only when every healthy upstream is full. The model name
  passes through untouched.
- **Health:** a poller GETs `/health` on each upstream every 5 s; a connect
  failure or first-response failure demotes the upstream immediately.
- **Retry:** a request is retried on another upstream only if nothing has been
  sent to the client yet. Responses pass through with framing intact (chunked
  SSE stays chunked).
- **Endpoints:** `GET /` (stats dashboard, no auth), `GET /api/stats` (same
  data as JSON, no auth), `GET /health` (no auth: upstream list + inflight),
  `GET /v1/models` (aggregated across upstreams), everything else proxied
  verbatim. The router adds no routes and translates nothing between API
  shapes; clients must use base URLs ending in `/v1`.
- **Client attribution:** a request may carry a project label in a header
  (default `X-Client-Project`, name set by `ROUTER_CLIENT_HEADER`). The router
  tracks requests, errors, and active streams per project and per upstream,
  and shows which project holds which slot on each upstream card. Without the
  label the router falls back to the `User-Agent`: aliases from
  `ROUTER_UA_LABELS` first, then built-in agent markers (`HermesAgent/`), then
  the SDK/runtime family the UA names (`openai-python`, `node`); requests
  whose UA identifies nothing are grouped under `unknown`. Attribution is
  informational only: it never gates, routes, or modifies a request.
- **Auth:** every request except `/health`, `/`, `/api/stats`, and
  `/favicon.ico` needs `Authorization: Bearer <ROUTER_API_KEY>`; the same
  key is used toward the upstreams.

## Configuration (env)

| Var | Meaning |
|---|---|
| `ROUTER_API_KEY` | required; client key AND upstream key |
| `ROUTER_UPSTREAMS` | comma-separated base URLs, e.g. `http://engine-a:8080,http://engine-b:8080`; optional `?slots=N` per entry sets the capacity shown on the dashboard |
| `ROUTER_PORT` | listen port (default 8180) |
| `ROUTER_CLIENT_HEADER` | header name a client may send to label its project (default `X-Client-Project`); requests without it count as `unknown` |
| `ROUTER_UA_LABELS` | optional comma-separated `pattern=label` aliases matched against the `User-Agent` when the project header is absent, e.g. `openai/python=hermes,node=pi`; overrides the built-in family labels |
| `ROUTER_VIP` | optional floating VIP address; when set, the dashboard header shows whether this host holds it (active node) or not (standby). The router must share the host network namespace to see the address |

## Dashboard

`GET /` serves a self-contained stats page (no external assets, dark/light
aware, auto-refreshes every 2 s): router totals — requests, active streams,
failovers, errors, uptime — and one card per upstream: health, current
streams, slots used vs free (optional `?slots=N` per upstream), request/error
counters, and last probe state. When any stream on an upstream reports a
project, that card also lists slot-by-slot occupancy (project and hold age);
a Clients section lists per-project totals with per-upstream breakdowns and
stays hidden while no client reports a project. When `ROUTER_VIP` is set,
the header also shows whether this host holds the VIP (active node) or not
(standby). `GET /api/stats` returns the same data as JSON. Like `/health`,
both are unauthenticated.

## Build & run

std-only, zero dependencies: the deploy image is a bare `rustc -O` over
`src/main.rs` (see Dockerfile). Cargo and the nix flake build the same source
for local dev; nix is not needed to deploy.

```sh
nix build            # or: cargo run   (env vars above)
DEPLOY_HOSTS="host-a host-b" ./build-deploy.sh   # builds llmrouter:<md5(src/main.rs)[0:12]> on each host's daemon
```

## Deploy

Deployment is managed out-of-repo (Terraform): the deploy config builds this
image on each host's daemon and should tag it
`llmrouter:<filemd5(src/main.rs)[0:12]>`, so a change to `src/` rolls out
automatically. `build-deploy.sh` mirrors that tag derivation and takes the
target hosts from `DEPLOY_HOSTS` (space-separated ssh targets); after
building, apply the infra config to recreate the router containers.

The `image` workflow publishes the same image to GHCR
(`ghcr.io/<owner>/llmrouter`) on every push to `main`, tagged
`md5(src/main.rs)[0:12]` and `latest`; pull requests build it without
pushing.

Verify:

```sh
curl -s http://<vip>:8180/health
curl -s -H "Authorization: Bearer <API_KEY>" http://<vip>:8180/v1/models
```

## License

Licensed under either of
[Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
