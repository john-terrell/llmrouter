#!/usr/bin/env sh
# Build the router image on each fleet host's own daemon (the kreuzwerker TF
# provider cannot build against remote daemons), tagged llmrouter:<md5 of
# src/main.rs> so it matches local.router_tag in homelab-tf
# applications/strata-router.tf. Run this whenever src/ changes, then
# `terragrunt apply` in homelab-tf/applications.
set -eu
cd "$(dirname "$0")"
HASH=$(md5 -q src/main.rs | cut -c1-12)
TAG="llmrouter:$HASH"
for host in p620 p510; do
  echo "==> building $TAG on $host"
  tar cz --exclude target --exclude .git --exclude result . | ssh "$host" docker build -t "$TAG" -
done
echo "built $TAG on p620 and p510"
