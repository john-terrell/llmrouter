# llmrouter

Least-busy OpenAI-compatible router for the homelab Strata fleet. One tiny
binary in front of the `strata serve` engines on p620 (RTX 3060 x2, CUDA) and
p510 (Arc Pro B70, SYCL), so the harness points at a single address.

```
clients ──> VIP 10.10.7.50:8180 (keepalived floats)
              ├── p620 10.10.7.51:8180 llmrouter ──┐
              └── p510 10.10.7.52:8180 llmrouter ──┤
                                                   ├── p620 engine :8080 (qwen4)
                                                   └── p510 engine :8080 (qwen4)
```

Both hosts run a router; keepalived (in homelab-tf
`applications/strata-router.tf`) floats VIP `10.10.7.50` to whichever is
healthy (p620 master prio 100, p510 backup 90; a track script probes the local
router every 1 s, `faultStatus 0` releases the VIP immediately on router
death). If the VIP host loses its engine, its router simply routes everything
to the other host.

## Behavior

- **Routing:** every upstream serves the same single model
  (`qwen4-35b-a3b-ud-q4_k_xl`), so the only decision is load: fewest in-flight
  requests wins. The model name passes through untouched.
- **Health:** a poller GETs `/health` on each upstream every 5 s; a connect
  failure or first-response failure demotes the upstream immediately.
- **Retry:** a request is retried on another upstream only if nothing has been
  sent to the client yet. Responses pass through with framing intact (chunked
  SSE stays chunked).
- **Endpoints:** `GET /health` (no auth: upstream list + inflight),
  `GET /v1/models` (aggregated across upstreams), everything else proxied
  verbatim. Note the strata engines serve only `/v1/chat/completions` and
  `/v1/models` — there is no `/v1/completions`, and clients must use base URLs
  ending in `/v1`.
- **Auth:** every request except `/health` needs `Authorization: Bearer
  <STRATA_API_KEY>`; the same key is used toward the upstreams.

## Configuration (env)

| Var | Meaning |
|---|---|
| `STRATA_API_KEY` | required; client key AND upstream key |
| `ROUTER_UPSTREAMS` | comma-separated base URLs, e.g. `http://10.10.7.51:8080,http://10.10.7.52:8080` |
| `ROUTER_PORT` | listen port (default 8180) |

## Build & run

std-only, zero dependencies: the deploy image is a bare `rustc -O` over
`src/main.rs` (see Dockerfile). Cargo and the nix flake build the same source
for local dev; nix is not needed to deploy.

```sh
nix build            # or: cargo run -- --unused   (env vars above)
./build-deploy.sh    # builds llmrouter:<md5(src/main.rs)[0:12]> on both hosts' daemons
```

## Deploy

Deployment is Terraform-managed in `~/Projects/john-terrell/homelab-tf`
(`applications/strata-router.tf`): the TF `docker_image` tag is
`llmrouter:<filemd5(src/main.rs)[0:12]>`, so after changing `src/`:

```sh
./build-deploy.sh
cd ~/Projects/john-terrell/homelab-tf/applications && direnv exec . terragrunt apply -auto-approve
```

Verify:

```sh
curl -s http://10.10.7.50:8180/health
curl -s -H "Authorization: Bearer $(pass api_tokens/openai_api_keys/local)" \
  http://10.10.7.50:8180/v1/models
```
