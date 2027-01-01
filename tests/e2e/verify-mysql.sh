#!/usr/bin/env bash
# Use only an ephemeral MySQL container. Never consume credentials from a live .env.
set -euo pipefail
cd "$(dirname "$0")/../.."
work=$(mktemp -d)
db=
cleanup() {
  if [[ -n "$db" ]]; then docker rm -fv "$db" >/dev/null; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
# These commits remain reachable even though v1.2.7 was reissued.
for pair in \
  v122:cf2e61ea0124350ad6104d83f945dd57e7157709 \
  v126:45edd47884064fd453c69179b86f0d5b093a0171 \
  first127:91dca476fc98b802f95a76608c26ad42a390d690 \
  v127:9bb2cbc243b755a81cd83373992c185bcfa4854a \
   v199:db6080f5aadd8662250c70476728b69964108f40
do
  git show "${pair#*:}:gost.sql" > "$work/${pair%:*}.sql"
done
export DB_HOST=127.0.0.1 DB_USER=fixture DB_NAME=fc2_test_http FC_DISPOSABLE_DB=1
export DB_PASSWORD JWT_SECRET DB_PORT PANEL_STATE="$work/state"
DB_PASSWORD=$(openssl rand -hex 24)
JWT_SECRET=$(openssl rand -hex 32)
db=$(docker run -d --tmpfs /var/lib/mysql:rw -p 127.0.0.1::3306 \
    -e MYSQL_ROOT_PASSWORD="$(openssl rand -hex 32)" -e MYSQL_DATABASE="$DB_NAME" \
    -e MYSQL_USER="$DB_USER" -e MYSQL_PASSWORD="$DB_PASSWORD" mysql:5.7 \
    --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci)
DB_PORT=$(docker inspect --format '{{(index (index .NetworkSettings.Ports "3306/tcp") 0).HostPort}}' "$db")
for i in {1..90}; do
  if docker exec "$db" sh -ec 'export MYSQL_PWD="$MYSQL_PASSWORD"; mysql -h127.0.0.1 -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "SELECT 1"' >/dev/null 2>&1; then
    break
  fi
  if [[ $i == 90 ]]; then echo "MySQL readiness timeout" >&2; exit 1; fi
  sleep 1
done
FLUX_TEST_DB_CONTAINER="$db" python3 tests/verify-nft-upgrade.py "$db" \
  "$work/v122.sql" "$work/v126.sql" "$work/first127.sql" "$work/v127.sql" "$work/v199.sql"
export FC_SERVICE_TEST="$work/service.test" FC_ENTRY_TEST="$work/entry.test"
(cd go-gost && go test -mod=readonly -c -o "$FC_ENTRY_TEST" .)
(cd go-gost/x && go test -mod=readonly -c -o "$FC_SERVICE_TEST" ./service)
cd panel
go vet -mod=readonly -tags dbtest ./...
go test -race -mod=readonly -count=1 -tags dbtest -v ./... | tee "$work/panel.log"
if grep -Eq -- '--- SKIP:' "$work/panel.log"; then
  echo "Unexpected panel test skips" >&2
  exit 1
fi
