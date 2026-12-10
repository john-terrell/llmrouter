#!/usr/bin/env sh
# Build the router image on each deploy host's own daemon (remote daemons
# cannot be built against directly), tagged llmrouter:<md5 of src/main.rs>
# so it matches the deploy config's image tag. Run this whenever src/
# changes, then apply the infra config.
#
# Deploy hosts come from DEPLOY_HOSTS (space-separated ssh targets):
#   DEPLOY_HOSTS="host-a host-b" ./build-deploy.sh
set -eu
cd "$(dirname "$0")"
HASH=$(md5 -q src/main.rs | cut -c1-12)
TAG="llmrouter:$HASH"
HOSTS="${DEPLOY_HOSTS:-}"
if [ -z "$HOSTS" ]; then
  echo "DEPLOY_HOSTS is required: space-separated ssh targets of the deploy hosts" >&2
  exit 1
fi
for host in $HOSTS; do
  echo "==> building $TAG on $host"
  tar cz --exclude target --exclude .git --exclude result . | ssh "$host" docker build -t "$TAG" -
done
echo "built $TAG on:$HOSTS"
