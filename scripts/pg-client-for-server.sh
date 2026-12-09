#!/usr/bin/env bash
# Puts a pg_dump and psql of the server's major version first on PATH, for a
# CI job whose Postgres service is newer than the runner's client: pg_dump
# refuses a server of a later major version. When the runner's client is
# already new enough this does nothing; otherwise it writes wrappers that run
# the client of the service image (same tag, host network) and adds them to
# GITHUB_PATH. Usage: scripts/pg-client-for-server.sh <image> <server-major>
set -euo pipefail

image=${1:?usage: pg-client-for-server.sh <image> <server-major>}
want=${2:?usage: pg-client-for-server.sh <image> <server-major>}

have=0
if command -v pg_dump >/dev/null; then
  have=$(pg_dump --version | grep -oE '[0-9]+' | head -1)
fi
if [ "$have" -ge "$want" ]; then
  echo "pg_dump $have serves Postgres $want"
  exit 0
fi

dir=${RUNNER_TEMP:-/tmp}/pg-client-$want
mkdir -p "$dir"
for tool in pg_dump psql; do
  cat >"$dir/$tool" <<WRAP
#!/usr/bin/env bash
exec docker run --rm -i --network host -v "\$PWD:\$PWD" -w "\$PWD" "$image" $tool "\$@"
WRAP
  chmod +x "$dir/$tool"
done
docker pull -q "$image" >/dev/null
echo "$dir" >>"${GITHUB_PATH:-/dev/null}"
echo "pg_dump $have is older than Postgres $want: using the clients of $image"
