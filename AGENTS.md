# llmrouter - agent notes

Single-file Rust proxy (`src/main.rs`) fronting a fleet of OpenAI-compatible
inference engines. Read README.md for behavior/deploy; these are the working
rules.

## Non-negotiables

- **std-only, zero dependencies, on purpose.** The deploy image is a bare
  `rustc -O src/main.rs` (Dockerfile). Do NOT add crates; if a change needs
  one, stop and discuss. Keep it one file.
- **Tag derivation is a contract.** The out-of-repo deploy config computes the
  image tag as `llmrouter:<filemd5(src/main.rs)[0:12]>` and `build-deploy.sh`
  mirrors it (`md5 -q | cut -c1-12`). If you change the source layout, both
  sides must change together.
- **No fleet information in this repo.** Hostnames, IPs, hardware, topology
  and credentials belong in deployment config (env vars, infra repo), never
  in source, docs or scripts. This is a generic tool.
- **No upstream JSON parsing beyond the deliberate scans.** `extract_models`
  / `extract_id` are balanced-brace/quoted-string scans that assume
  engine-generated payloads (flat strings, no escapes in ids). Fine for
  well-behaved engines; revisit if upstreams ever return hostile JSON.

## Upstream engine facts

- The engines serve **only** `/v1/chat/completions` and `/v1/models`. There is
  no `/v1/completions` and no unprefixed routes; `/v1/completions` 404s at the
  engine. Do not add translation shims unless the owner explicitly asks -
  clients are expected to use base URLs ending in `/v1`.
- All upstreams serve the same model(s); routing is load-only (fewest
  in-flight wins).

## Deploy & verify

```sh
DEPLOY_HOSTS="host-a host-b" ./build-deploy.sh   # builds on each host's daemon
# apply the out-of-repo infra config to recreate the router containers
curl -s http://<vip>:8180/health                 # all upstreams healthy:true
```

Failover check (safe any time): `docker stop` the router on the VIP host,
expect the VIP on the standby within ~5 s, `docker start` to preempt back.

## Gotchas

- `docker stop` on a router with the VIP gives a ~2-4 s dual-holder window
  (faultStatus 0 release + preempt); traffic still served, ARP picks one.
- The engine containers are `restart=unless-stopped` but the engine reloads
  the model (~46 s) after any container restart; `/health` on the router
  reports upstreams unhealthy until then - that's correct, not a router bug.
- mDNS names can resolve to the VIP; use IPs or host-specific names for
  host-specific access.
