# llmrouter - agent notes

Single-file Rust proxy (`src/main.rs`) fronting the homelab Strata fleet.
Read README.md for behavior/deploy; these are the working rules.

## Non-negotiables

- **std-only, zero dependencies, on purpose.** The deploy image is a bare
  `rustc -O src/main.rs` (Dockerfile). Do NOT add crates; if a change needs
  one, stop and discuss. Keep it one file.
- **Tag derivation is a contract.** homelab-tf `applications/strata-router.tf`
  computes the image tag as `llmrouter:<filemd5(src/main.rs)[0:12]>` and
  `build-deploy.sh` mirrors it (`md5 -q | cut -c1-12`). If you change the
  source layout, both sides must change together.
- **No upstream JSON parsing beyond the deliberate scans.** `extract_models`
  / `extract_id` are balanced-brace/quoted-string scans that assume
  engine-generated payloads (flat strings, no escapes in ids). Fine for strata
  responses; revisit if upstreams ever return hostile JSON.

## Fleet facts (2026-12)

- Upstreams are `strata serve` engines on p620 (`10.10.7.51:8080`, CUDA) and
  p510 (`10.10.7.52:8080`, SYCL). Single model on both:
  `qwen4-35b-a3b-ud-q4_k_xl`.
- strata serves **only** `/v1/chat/completions` and `/v1/models`. There is no
  `/v1/completions` and no unprefixed routes; `/v1/completions` 404s at the
  engine. Do not add translation shims unless the owner explicitly asks -
  clients are expected to use base URLs ending in `/v1`.
- VIP `10.10.7.50` (keepalived, same repo/dir in homelab-tf). Hosts share
  `10.10.0.0/21`; VRID 51; track script probes `127.0.0.1:8180` every 1 s.
- API key everywhere: `pass api_tokens/openai_api_keys/local` (env
  `TF_VAR_api_key_local` in TF, `STRATA_API_KEY` here, `apiKey` in
  `~/.omp/agent/models.yml` provider `Fleet-Strata(p620+p510)`).

## Deploy & verify

```sh
./build-deploy.sh                                   # builds on both hosts' daemons
cd ~/Projects/john-terrell/homelab-tf/applications
direnv exec . terragrunt apply -auto-approve        # recreates both router containers
curl -s http://10.10.7.50:8180/health               # both upstreams healthy:true
```

Failover check (safe any time): `docker stop strata-router` on the VIP host
(p620), expect the VIP on p510 within ~5 s, `docker start strata-router` to
preempt back.

## Gotchas

- `docker stop` on a router with the VIP gives a ~2-4 s dual-holder window
  (faultStatus 0 release + preempt); traffic still served, ARP picks one.
- The `strata` containers are `restart=unless-stopped` but the engine reloads
  the model (~46 s) after any container restart; `/health` on the router
  reports upstreams unhealthy until then - that's correct, not a router bug.
- mDNS names (`p620.local`/`p510.local`) can resolve to the VIP; use IPs or
  `*.coolpeople.io` for host-specific access.
